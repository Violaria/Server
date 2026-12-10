//! ComfyUI Job ownership, submission and scoped recovery.
use crate::*;
use ArmillaryCore::{
    CapabilityDriver, JobContext, JobExecutor, JobExecutorSpec, JobOutput, SessionMediaPort,
};
use ArmillaryDrivers::ComfyUi::ComfyUi;
use async_trait::async_trait;

const KIND: &str = "mediaRender";
const QUERY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) struct RenderJob {
    pub capabilities: Arc<CapabilityRouting::Capabilities>,
    pub driver: Arc<ComfyUi>,
    pub store: Store,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Binding {
    remoteId: String,
    resolved: ResolvedCapability,
    body: Value,
}

fn invalidBinding() -> Fault {
    Fault::new(
        "render.binding",
        "The approved rendering binding is unavailable or invalid",
    )
}

fn binding(context: &JobContext) -> Result<Binding> {
    let value = &context.binding.as_ref().ok_or_else(invalidBinding)?.value;
    let parsed: Binding = serde_json::from_value(value.clone()).map_err(|_| invalidBinding())?;
    let id = uuid::Uuid::parse_str(&parsed.remoteId).map_err(|_| invalidBinding())?;
    if id.to_string() != parsed.remoteId {
        return Err(invalidBinding());
    }
    Ok(parsed)
}

/// ComfyUI coerces typed graph inputs such as CFG from 1 to 1.0.
fn sameGraph(approved: &Value, reported: &Value) -> bool {
    match (approved, reported) {
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, value)| b.get(key).is_some_and(|other| sameGraph(value, other)))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| sameGraph(a, b))
        }
        (Value::Number(a), Value::Number(b)) if a.is_f64() != b.is_f64() => {
            let (float, integer) = if a.is_f64() { (a, b) } else { (b, a) };
            let integer = integer
                .as_i64()
                .map(i128::from)
                .or_else(|| integer.as_u64().map(i128::from));
            // Keep the original integer exact, including seeds above 2^53. The
            // float-to-i128 cast cannot alias an i64 or u64 when it saturates.
            float
                .as_f64()
                .filter(|value| value.fract() == 0.0)
                .is_some_and(|value| Some(value as i128) == integer)
        }
        _ => approved == reported,
    }
}

fn now() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

fn failed(code: &str) -> JobOutcome {
    JobOutcome {
        content: json!({"code":code}),
        isError: true,
        artifacts: vec![],
        receipt: None,
    }
}

impl RenderJob {
    fn resolved<'a>(
        &self,
        context: &'a SessionContext,
        input: &Value,
    ) -> Result<(&'a ResolvedCapability, CapabilityCall)> {
        let call = serde_json::from_value(input.clone()).map_err(|_| {
            Fault::new(
                "render.input",
                "Expected a pinned rendering alias and prompt",
            )
        })?;
        let resolved = self.capabilities.resolve(context, &call)?;
        self.driver.validate(resolved)?;
        Ok((resolved, call))
    }

    async fn result(
        &self,
        context: &JobContext,
        binding: &Binding,
        status: &Value,
    ) -> Result<JobOutcome> {
        let node = binding.resolved.binding.parameters["outputNode"]
            .as_str()
            .ok_or_else(invalidBinding)?;
        let items = status["outputs"][node]["images"]
            .as_array()
            .filter(|items| !items.is_empty() && items.len() <= 4)
            .ok_or_else(|| {
                Fault::new("render.output", "ComfyUI rendered no bounded image result")
            })?;
        if !sameGraph(&binding.body["prompt"], &status["workflow"]["prompt"]) {
            return Err(Fault::new(
                "render.identity",
                "Stored ComfyUI graph differs from the approved graph",
            ));
        }
        let mut artifacts = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            let bytes = self
                .driver
                .image(&binding.resolved, &binding.remoteId, item)
                .await?;
            let image = tokio::task::spawn_blocking(move || {
                let media = ArmillaryDrivers::Media::inspect(&bytes)?;
                Ok::<_, Fault>((bytes, media))
            })
            .await
            .map_err(|_| {
                Fault::new("task.renderDecode", "Rendered image could not be decoded")
            })??;
            let (bytes, media) = image;
            if !matches!(media.contentType, "image/png" | "image/jpeg") {
                return Err(Fault::new(
                    "render.output",
                    "Rendered output is not PNG or JPEG",
                ));
            }
            let metadata = json!({"kind":"mediaResult","jobId":context.jobId,"remoteId":binding.remoteId,"outputIndex":index,
                "binding":binding.resolved.binding.id,"revision":binding.resolved.binding.revision,
                "graphSha256":ArmillaryCore::StableJson::digest(&binding.body["prompt"]),"format":media.properties});
            artifacts.push(
                self.store
                    .publishMedia(&context.sessionId, &bytes, media.contentType, metadata)
                    .await?,
            );
        }
        Ok(JobOutcome {
            content: json!({"remoteId":binding.remoteId,"images":artifacts.iter().map(|artifact| &artifact.id).collect::<Vec<_>>()}),
            isError: false,
            artifacts,
            receipt: None,
        })
    }

    async fn drive(
        &self,
        context: &JobContext,
        binding: &Binding,
        deadline: u64,
        reporter: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let mut reported = String::new();
        let mut cancelled = false;
        loop {
            if now() >= deadline {
                return Err(Fault::new(
                    "render.timeout",
                    "Rendering deadline passed with an unresolved provider state",
                ));
            }
            if context
                .control
                .stopping
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Fault::new(
                    "render.interrupted",
                    "Host is stopping with a bound rendering Job",
                ));
            }
            let status = match self
                .driver
                .status(&binding.resolved, &binding.remoteId)
                .await
            {
                Ok(status) => status,
                Err(error) if error.code == "render.unknown" && cancelled => {
                    return Ok(failed("render.cancelled"));
                }
                Err(error)
                    if matches!(error.code.as_str(), "render.unavailable" | "render.unknown") =>
                {
                    tokio::time::sleep(QUERY_INTERVAL).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let state = status["status"]
                .as_str()
                .ok_or_else(|| Fault::new("render.protocol", "ComfyUI Job has no status"))?;
            if state != reported {
                reporter
                    .append("stdout", &format!("{} {state}", binding.remoteId), false)
                    .await?;
                reported = state.into();
            }
            match state {
                "completed" => return self.result(context, binding, &status).await,
                "failed" => return Ok(failed("render.failed")),
                "cancelled" => return Ok(failed("render.cancelled")),
                "pending" | "in_progress" => {}
                _ => {
                    return Err(Fault::new(
                        "render.protocol",
                        "ComfyUI returned an unknown Job status",
                    ));
                }
            }
            if context.control.cancel.is_cancelled() && !cancelled {
                cancelled = self
                    .driver
                    .cancel(&binding.resolved, &binding.remoteId)
                    .await?;
            }
            tokio::time::sleep(QUERY_INTERVAL).await;
        }
    }
}

#[async_trait]
impl JobExecutor for RenderJob {
    fn RegisteredClass(&self) -> ArmillaryCore::ExecutionClass {
        ArmillaryCore::ExecutionClass::Capability
    }
    fn specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            kind: KIND.into(),
            inputSchema: CapabilityRouting::genericInput(),
            implementationDigest: ArmillaryCore::digest(b"armillaryMediaRenderJob"),
        }
    }

    fn specificationFor(&self, snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        let entries: BTreeMap<_, _> = snapshot
            .capabilityBindings
            .as_ref()?
            .iter()
            .filter(|(_, resolved)| {
                resolved.capability.sideEffect == SideEffect::Reconcile
                    && self.driver.validate(resolved).is_ok()
            })
            .map(|(alias, resolved)| (alias.clone(), resolved.capability.inputSchema.clone()))
            .collect();
        if entries.is_empty() {
            return None;
        }
        Some(JobExecutorSpec {
            inputSchema: ArmillaryCore::taggedInputSchema("binding", "input", &entries),
            ..self.specification()
        })
    }

    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan> {
        let (resolved, call) = self.resolved(context, input)?;
        self.driver.requestBody(resolved, &call.input, "preview")?;
        Ok(JobPlan {
            kind: KIND.into(),
            executorDigest: self.specification().implementationDigest,
            sideEffect: SideEffect::Reconcile,
            input: input.clone(),
            prepared: json!(resolved),
            timeoutSeconds: resolved.binding.timeoutSeconds,
            outputLimitBytes: crate::Limits::JOB_OUTPUT_BYTES,
        })
    }

    fn resource(&self, plan: &JobPlan) -> Result<Option<ArmillaryCore::JobResource>> {
        let resolved: ResolvedCapability = serde_json::from_value(plan.prepared.clone())
            .map_err(|error| Fault::new("job.plan", error.to_string()))?;
        Ok(Some(ArmillaryCore::JobResource {
            scheduler: self.capabilities.scheduler.clone(),
            group: resolved.instance.resourceGroup,
            capacity: resolved.instance.maxConcurrency,
        }))
    }

    fn recoverable(&self) -> bool {
        true
    }

    async fn bind(&self, context: &JobContext, plan: &JobPlan) -> Result<Option<JobBinding>> {
        let (resolved, call) = self.resolved(context, &plan.input)?;
        if plan.prepared != json!(resolved) {
            return Err(invalidBinding());
        }
        let remoteId = uuid::Uuid::new_v4().to_string();
        let body = self.driver.requestBody(resolved, &call.input, &remoteId)?;
        let value = Binding {
            remoteId,
            resolved: resolved.clone(),
            body,
        };
        Ok(Some(JobBinding {
            executorDigest: plan.executorDigest.clone(),
            expiresAt: now() + plan.timeoutSeconds * 1000,
            value: json!(value),
        }))
    }

    async fn observe(&self, context: &JobContext, _after: &str) -> Result<JobObservation> {
        let binding = binding(context)?;
        let status = self
            .driver
            .status(&binding.resolved, &binding.remoteId)
            .await?;
        let state = status["status"]
            .as_str()
            .ok_or_else(|| Fault::new("render.protocol", "Rendering status is missing"))?;
        Ok(JobObservation {
            value: json!({"remoteId":binding.remoteId,"status":state}),
            text: state.into(),
            truncated: false,
        })
    }

    async fn stop(&self, context: &JobContext) -> Result<()> {
        let binding = binding(context)?;
        self.driver
            .cancel(&binding.resolved, &binding.remoteId)
            .await?;
        Ok(())
    }

    async fn execute(
        &self,
        context: &JobContext,
        plan: &JobPlan,
        reporter: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let binding = binding(context)?;
        if plan.prepared != json!(binding.resolved) {
            return Err(invalidBinding());
        }
        let instance = &binding.resolved.instance;
        let deadline = context
            .binding
            .as_ref()
            .ok_or_else(invalidBinding)?
            .expiresAt;
        let recoveryWindow = if context.recovering {
            deadline.max(now() + 1500)
        } else {
            deadline
        };
        let newCall = tokio_util::sync::CancellationToken::new();
        let cancel = if context.recovering {
            &newCall
        } else {
            &context.control.cancel
        };
        let grant = self
            .capabilities
            .scheduler
            .acquireForJob(
                Some(&context.jobId),
                &instance.resourceGroup,
                instance.maxConcurrency,
                16,
                30000,
                cancel,
            )
            .await;
        let _permit = match grant {
            Ok(permit) => permit,
            Err(error) if !context.recovering => return Ok(failed(&error.code)),
            Err(error) => return Err(error),
        };
        if !context.recovering {
            if context.control.cancel.is_cancelled() {
                return Ok(failed("render.cancelled"));
            }
            if now() >= deadline {
                return Ok(failed("render.queueTimeout"));
            }
            match self
                .driver
                .submit(&binding.resolved, &binding.remoteId, &binding.body)
                .await
            {
                Ok(()) => {}
                Err(error) if error.code == "render.rejected" => return Ok(failed(&error.code)),
                Err(error) if error.code == "render.unavailable" => {}
                Err(error) => return Err(error),
            }
        }
        self.drive(context, &binding, recoveryWindow, reporter)
            .await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn graphIdentityAcceptsOnlyExactlyEquivalentNumbers() {
        let approved = json!({"7": {"class_type": "KSampler", "inputs": {
            "cfg": 1, "denoise": 1, "seed": 9_007_199_254_740_993u64,
            "model": ["1", 0]
        }}});
        let mut reported = approved.clone();
        reported["7"]["inputs"]["cfg"] = json!(1.0);
        reported["7"]["inputs"]["denoise"] = json!(1.0);
        assert!(sameGraph(&approved, &reported));
        reported["7"]["inputs"]["seed"] = json!(9_007_199_254_740_992.0);
        assert!(!sameGraph(&approved, &reported));
        reported["7"]["inputs"]["seed"] = approved["7"]["inputs"]["seed"].clone();
        reported["7"]["inputs"]["cfg"] = json!(1.5);
        assert!(!sameGraph(&approved, &reported));
        reported["7"]["inputs"]["cfg"] = json!("1");
        assert!(!sameGraph(&approved, &reported));
        reported["7"]["inputs"]["cfg"] = json!(1.0);
        reported["7"]["inputs"]["model"] = json!(["1", 1]);
        assert!(!sameGraph(&approved, &reported));
        assert!(!sameGraph(
            &json!(u64::MAX),
            &json!(18_446_744_073_709_551_616.0)
        ));
        assert!(sameGraph(&json!(-3), &json!(-3.0)));
    }
}
