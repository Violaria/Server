//! ComfyUI Job ownership, submission and scoped recovery.
use crate::*;
use ArmillaryDrivers::ComfyUi::ComfyUi;
use ArmillaryServerPorts::{
    CapabilityDriver, JobContext, JobExecutor, JobExecutorSpec, JobOutput, SessionMediaPort,
};
use async_trait::async_trait;

const Kind: &str = "MediaRender";
const QueryInterval: Duration = Duration::from_secs(1);

pub(crate) struct RenderJob {
    pub Capabilities: Arc<CapabilityRouting::Capabilities>,
    pub Driver: Arc<ComfyUi>,
    pub Store: Store,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    RemoteId: String,
    Resolved: ResolvedCapability,
    Body: Value,
}

fn InvalidBinding() -> Fault {
    Fault::New(
        "Render.Binding",
        "The approved rendering binding is unavailable or invalid",
    )
}

fn Binding(Context: &JobContext) -> Result<Binding> {
    let Value = &Context.Binding.as_ref().ok_or_else(InvalidBinding)?.Value;
    let Parsed: Binding = serde_json::from_value(Value.clone()).map_err(|_| InvalidBinding())?;
    let Id = uuid::Uuid::parse_str(&Parsed.RemoteId).map_err(|_| InvalidBinding())?;
    if Id.to_string() != Parsed.RemoteId {
        return Err(InvalidBinding());
    }
    Ok(Parsed)
}

/// ComfyUI coerces typed graph inputs such as CFG from 1 to 1.0.
fn SameGraph(Approved: &Value, Reported: &Value) -> bool {
    match (Approved, Reported) {
        (Value::Object(A), Value::Object(B)) => {
            A.len() == B.len()
                && A.iter()
                    .all(|(Key, Value)| B.get(Key).is_some_and(|Other| SameGraph(Value, Other)))
        }
        (Value::Array(A), Value::Array(B)) => {
            A.len() == B.len() && A.iter().zip(B).all(|(A, B)| SameGraph(A, B))
        }
        (Value::Number(A), Value::Number(B)) if A.is_f64() != B.is_f64() => {
            let (Float, Integer) = if A.is_f64() { (A, B) } else { (B, A) };
            let Integer = Integer
                .as_i64()
                .map(i128::from)
                .or_else(|| Integer.as_u64().map(i128::from));
            // Keep the original integer exact, including seeds above 2^53. The
            // float-to-i128 cast cannot alias an i64 or u64 when it saturates.
            Float
                .as_f64()
                .filter(|Value| Value.fract() == 0.0)
                .is_some_and(|Value| Some(Value as i128) == Integer)
        }
        _ => Approved == Reported,
    }
}

fn Now() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

fn Failed(Code: &str) -> JobOutcome {
    JobOutcome {
        Content: json!({"Code":Code}),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}

impl RenderJob {
    fn Resolved<'a>(
        &self,
        Context: &'a SessionContext,
        Input: &Value,
    ) -> Result<(&'a ResolvedCapability, CapabilityCall)> {
        let Call = serde_json::from_value(Input.clone()).map_err(|_| {
            Fault::New(
                "Render.Input",
                "Expected a pinned rendering alias and prompt",
            )
        })?;
        let Resolved = self.Capabilities.Resolve(Context, &Call)?;
        self.Driver.Validate(Resolved)?;
        Ok((Resolved, Call))
    }

    async fn Result(
        &self,
        Context: &JobContext,
        Binding: &Binding,
        Status: &Value,
    ) -> Result<JobOutcome> {
        let Node = Binding.Resolved.Binding.Parameters["OutputNode"]
            .as_str()
            .ok_or_else(InvalidBinding)?;
        let Items = Status["outputs"][Node]["images"]
            .as_array()
            .filter(|Items| !Items.is_empty() && Items.len() <= 4)
            .ok_or_else(|| {
                Fault::New("Render.Output", "ComfyUI rendered no bounded image result")
            })?;
        if !SameGraph(&Binding.Body["prompt"], &Status["workflow"]["prompt"]) {
            return Err(Fault::New(
                "Render.Identity",
                "Stored ComfyUI graph differs from the approved graph",
            ));
        }
        let mut Artifacts = Vec::with_capacity(Items.len());
        for (Index, Item) in Items.iter().enumerate() {
            let Bytes = self
                .Driver
                .Image(&Binding.Resolved, &Binding.RemoteId, Item)
                .await?;
            let Image = tokio::task::spawn_blocking(move || {
                let Media = ArmillaryDrivers::Media::Inspect(&Bytes)?;
                Ok::<_, Fault>((Bytes, Media))
            })
            .await
            .map_err(|_| {
                Fault::New("Task.RenderDecode", "Rendered image could not be decoded")
            })??;
            let (Bytes, Media) = Image;
            if !matches!(Media.ContentType, "image/png" | "image/jpeg") {
                return Err(Fault::New(
                    "Render.Output",
                    "Rendered output is not PNG or JPEG",
                ));
            }
            let Metadata = json!({"Kind":"MediaResult","JobId":Context.JobId,"RemoteId":Binding.RemoteId,"OutputIndex":Index,
                "Binding":Binding.Resolved.Binding.Id,"Revision":Binding.Resolved.Binding.Revision,
                "GraphSha256":ArmillaryServerPorts::StableJson::Digest(&Binding.Body["prompt"]),"Format":Media.Properties});
            Artifacts.push(
                self.Store
                    .PublishMedia(&Context.SessionId, &Bytes, Media.ContentType, Metadata)
                    .await?,
            );
        }
        Ok(JobOutcome {
            Content: json!({"RemoteId":Binding.RemoteId,"Images":Artifacts.iter().map(|Artifact| &Artifact.Id).collect::<Vec<_>>()}),
            IsError: false,
            Artifacts,
            Receipt: None,
        })
    }

    async fn Drive(
        &self,
        Context: &JobContext,
        Binding: &Binding,
        Deadline: u64,
        Reporter: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let mut Reported = String::new();
        let mut Cancelled = false;
        loop {
            if Now() >= Deadline {
                return Err(Fault::New(
                    "Render.Timeout",
                    "Rendering deadline passed with an unresolved provider state",
                ));
            }
            if Context
                .Control
                .Stopping
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Fault::New(
                    "Render.Interrupted",
                    "Host is stopping with a bound rendering Job",
                ));
            }
            let Status = match self
                .Driver
                .Status(&Binding.Resolved, &Binding.RemoteId)
                .await
            {
                Ok(Status) => Status,
                Err(Error) if Error.Code == "Render.Unknown" && Cancelled => {
                    return Ok(Failed("Render.Cancelled"));
                }
                Err(Error)
                    if matches!(Error.Code.as_str(), "Render.Unavailable" | "Render.Unknown") =>
                {
                    tokio::time::sleep(QueryInterval).await;
                    continue;
                }
                Err(Error) => return Err(Error),
            };
            let State = Status["status"]
                .as_str()
                .ok_or_else(|| Fault::New("Render.Protocol", "ComfyUI Job has no status"))?;
            if State != Reported {
                Reporter
                    .Append("Stdout", &format!("{} {State}", Binding.RemoteId), false)
                    .await?;
                Reported = State.into();
            }
            match State {
                "completed" => return self.Result(Context, Binding, &Status).await,
                "failed" => return Ok(Failed("Render.Failed")),
                "cancelled" => return Ok(Failed("Render.Cancelled")),
                "pending" | "in_progress" => {}
                _ => {
                    return Err(Fault::New(
                        "Render.Protocol",
                        "ComfyUI returned an unknown Job status",
                    ));
                }
            }
            if Context.Control.Cancel.is_cancelled() && !Cancelled {
                Cancelled = self
                    .Driver
                    .Cancel(&Binding.Resolved, &Binding.RemoteId)
                    .await?;
            }
            tokio::time::sleep(QueryInterval).await;
        }
    }
}

#[async_trait]
impl JobExecutor for RenderJob {
    fn RegisteredClass(&self) -> ArmillaryServerPorts::ExecutionClass {
        ArmillaryServerPorts::ExecutionClass::Capability
    }
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: Kind.into(),
            InputSchema: CapabilityRouting::GenericInput(),
            ImplementationDigest: ArmillaryServerPorts::Digest(b"armillaryMediaRenderJob"),
        }
    }

    fn SpecificationFor(&self, Snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        let Entries: BTreeMap<_, _> = Snapshot
            .CapabilityBindings
            .as_ref()?
            .iter()
            .filter(|(_, Resolved)| {
                Resolved.Capability.SideEffect == SideEffect::Reconcile
                    && self.Driver.Validate(Resolved).is_ok()
            })
            .map(|(Alias, Resolved)| (Alias.clone(), Resolved.Capability.InputSchema.clone()))
            .collect();
        if Entries.is_empty() {
            return None;
        }
        Some(JobExecutorSpec {
            InputSchema: ArmillaryServerPorts::TaggedInputSchema("Binding", "Input", &Entries),
            ..self.Specification()
        })
    }

    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        let (Resolved, Call) = self.Resolved(Context, Input)?;
        self.Driver.RequestBody(Resolved, &Call.Input, "preview")?;
        Ok(JobPlan {
            Kind: Kind.into(),
            ExecutorDigest: self.Specification().ImplementationDigest,
            SideEffect: SideEffect::Reconcile,
            Input: Input.clone(),
            Prepared: json!(Resolved),
            TimeoutSeconds: Resolved.Binding.TimeoutSeconds,
            OutputLimitBytes: crate::Limits::JobOutputBytes,
        })
    }

    fn Resource(&self, Plan: &JobPlan) -> Result<Option<ArmillaryServerPorts::JobResource>> {
        let Resolved: ResolvedCapability = serde_json::from_value(Plan.Prepared.clone())
            .map_err(|Error| Fault::New("Job.Plan", Error.to_string()))?;
        Ok(Some(ArmillaryServerPorts::JobResource {
            Scheduler: self.Capabilities.Scheduler.clone(),
            Group: Resolved.Instance.ResourceGroup,
            Capacity: Resolved.Instance.MaxConcurrency,
        }))
    }

    fn Recoverable(&self) -> bool {
        true
    }

    async fn Bind(&self, Context: &JobContext, Plan: &JobPlan) -> Result<Option<JobBinding>> {
        let (Resolved, Call) = self.Resolved(Context, &Plan.Input)?;
        if Plan.Prepared != json!(Resolved) {
            return Err(InvalidBinding());
        }
        let RemoteId = uuid::Uuid::new_v4().to_string();
        let Body = self.Driver.RequestBody(Resolved, &Call.Input, &RemoteId)?;
        let Value = Binding {
            RemoteId,
            Resolved: Resolved.clone(),
            Body,
        };
        Ok(Some(JobBinding {
            ExecutorDigest: Plan.ExecutorDigest.clone(),
            ExpiresAt: Now() + Plan.TimeoutSeconds * 1000,
            Value: json!(Value),
        }))
    }

    async fn Observe(&self, Context: &JobContext, _After: &str) -> Result<JobObservation> {
        let Binding = Binding(Context)?;
        let Status = self
            .Driver
            .Status(&Binding.Resolved, &Binding.RemoteId)
            .await?;
        let State = Status["status"]
            .as_str()
            .ok_or_else(|| Fault::New("Render.Protocol", "Rendering status is missing"))?;
        Ok(JobObservation {
            Value: json!({"RemoteId":Binding.RemoteId,"Status":State}),
            Text: State.into(),
            Truncated: false,
        })
    }

    async fn Stop(&self, Context: &JobContext) -> Result<()> {
        let Binding = Binding(Context)?;
        self.Driver
            .Cancel(&Binding.Resolved, &Binding.RemoteId)
            .await?;
        Ok(())
    }

    async fn Execute(
        &self,
        Context: &JobContext,
        Plan: &JobPlan,
        Reporter: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let Binding = Binding(Context)?;
        if Plan.Prepared != json!(Binding.Resolved) {
            return Err(InvalidBinding());
        }
        let Instance = &Binding.Resolved.Instance;
        let Deadline = Context
            .Binding
            .as_ref()
            .ok_or_else(InvalidBinding)?
            .ExpiresAt;
        let RecoveryWindow = if Context.Recovering {
            Deadline.max(Now() + 1500)
        } else {
            Deadline
        };
        let NewCall = tokio_util::sync::CancellationToken::new();
        let Cancel = if Context.Recovering {
            &NewCall
        } else {
            &Context.Control.Cancel
        };
        let Grant = self
            .Capabilities
            .Scheduler
            .AcquireForJob(
                Some(&Context.JobId),
                &Instance.ResourceGroup,
                Instance.MaxConcurrency,
                16,
                30000,
                Cancel,
            )
            .await;
        let _Permit = match Grant {
            Ok(Permit) => Permit,
            Err(Error) if !Context.Recovering => return Ok(Failed(&Error.Code)),
            Err(Error) => return Err(Error),
        };
        if !Context.Recovering {
            if Context.Control.Cancel.is_cancelled() {
                return Ok(Failed("Render.Cancelled"));
            }
            if Now() >= Deadline {
                return Ok(Failed("Render.QueueTimeout"));
            }
            match self
                .Driver
                .Submit(&Binding.Resolved, &Binding.RemoteId, &Binding.Body)
                .await
            {
                Ok(()) => {}
                Err(Error) if Error.Code == "Render.Rejected" => return Ok(Failed(&Error.Code)),
                Err(Error) if Error.Code == "Render.Unavailable" => {}
                Err(Error) => return Err(Error),
            }
        }
        self.Drive(Context, &Binding, RecoveryWindow, Reporter)
            .await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn GraphIdentityAcceptsOnlyExactlyEquivalentNumbers() {
        let Approved = json!({"7": {"class_type": "KSampler", "inputs": {
            "cfg": 1, "denoise": 1, "seed": 9_007_199_254_740_993u64,
            "model": ["1", 0]
        }}});
        let mut Reported = Approved.clone();
        Reported["7"]["inputs"]["cfg"] = json!(1.0);
        Reported["7"]["inputs"]["denoise"] = json!(1.0);
        assert!(SameGraph(&Approved, &Reported));
        Reported["7"]["inputs"]["seed"] = json!(9_007_199_254_740_992.0);
        assert!(!SameGraph(&Approved, &Reported));
        Reported["7"]["inputs"]["seed"] = Approved["7"]["inputs"]["seed"].clone();
        Reported["7"]["inputs"]["cfg"] = json!(1.5);
        assert!(!SameGraph(&Approved, &Reported));
        Reported["7"]["inputs"]["cfg"] = json!("1");
        assert!(!SameGraph(&Approved, &Reported));
        Reported["7"]["inputs"]["cfg"] = json!(1.0);
        Reported["7"]["inputs"]["model"] = json!(["1", 1]);
        assert!(!SameGraph(&Approved, &Reported));
        assert!(!SameGraph(
            &json!(u64::MAX),
            &json!(18_446_744_073_709_551_616.0)
        ));
        assert!(SameGraph(&json!(-3), &json!(-3.0)));
    }
}
