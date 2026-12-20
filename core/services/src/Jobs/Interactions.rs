use super::*;
use ArmillaryServerPorts::JobContext;

enum Origin<'a> {
    Operator(&'a str),
    Tool(&'a SessionContext, &'a ToolCall),
}

async fn Bounded<T>(Future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(Duration::from_millis(LimitJobControlMilliseconds), Future)
        .await
        .map_err(|_| {
            Fault::New(
                "Job.InteractionUnknown",
                "Executor control did not reply within its deadline",
            )
        })?
}

pub(super) fn Arguments(Call: &ToolCall) -> Result<(String, JobInteractionRequest)> {
    let Id = Call.Arguments["JobId"]
        .as_str()
        .ok_or_else(|| Fault::New("Job.Input", "Expected Job ID"))?;
    let Request = serde_json::from_value(Call.Arguments["Request"].clone())
        .map_err(|Error| Fault::New("Job.Input", Error.to_string()))?;
    Ok((Id.into(), Request))
}

impl JobManager {
    pub(super) async fn StopBound(&self, Session: &str, Id: &str) -> Result<()> {
        let (Job, Context) = self.BoundContext(Session, Id).await?;
        Bounded(self.RegisteredForJob(&Job).await?.Executor.Stop(&Context)).await
    }
    async fn BoundContext(&self, Session: &str, Id: &str) -> Result<(JobView, JobContext)> {
        let Job = self.Store.Job(Session, Id).await?;
        let Owner = self.Store.Session(Session).await?;
        let Context = JobContext {
            Session: SessionContext {
                WorktreeId: Owner.Worktree.as_ref().map(|Worktree| Worktree.Id.clone()),
                SessionId: Session.into(),
                RunId: Job.Summary.RunId.clone(),
                WorkspaceId: Owner.WorkspaceId,
                Snapshot: self.Store.RunSnapshot(&Job.Summary.RunId).await?,
                Control: Arc::new(Control::default()),
                ModelTools: Default::default(),
                GatewaySelection: None,
                ModelControls: None,
            },
            JobId: Id.into(),
            CallId: Job.Summary.CallId.clone(),
            Binding: self.Store.JobBinding(Session, Id).await?,
            Recovering: true,
        };
        Ok((Job, Context))
    }

    pub async fn RecoverBindings(self: &Arc<Self>) -> Result<()> {
        // Rebuild every claim before probing any external owner or scheduling new work.
        for (Session, Id, Group, Capacity) in self.Store.JobPermitOwners().await? {
            let (Job, Context) = self.BoundContext(&Session, &Id).await?;
            let Entry = self.RegisteredForJob(&Job).await?;
            let Request = JobAdmissionPolicy::Request {
                Job: Id.clone(),
                Session: Session.clone(),
                Principal: self.Store.SessionPrincipal(&Session).await?,
                Workspace: Entry.Executor.WorkspaceGate(&Context.Session)?,
            };
            let Grant = self
                .RecoverGrant(
                    &Request,
                    ExecutionSeconds(&Job.Preview.Job, Context.Binding.as_ref())
                        + ExecutorSettlementSeconds,
                )
                .await?;
            let Hold = if let Some(Group) = Group {
                let Resource = Entry.Executor.Resource(&Job.Preview.Job)?.ok_or_else(|| {
                    Fault::New("Job.Adoption", "Job resource declaration is missing")
                })?;
                if Resource.Group != Group || Capacity != Some(Resource.Capacity as i64) {
                    return Err(Fault::New(
                        "Job.Adoption",
                        "Persisted resource differs from the approved Job",
                    ));
                }
                Some(Resource.TryHold(&Id).await?.ok_or_else(|| {
                    Fault::New("Job.Adoption", "Restored resource claims exceed capacity")
                })?)
            } else {
                None
            };
            self.Permits.lock().await.insert(Id, (Grant, Hold));
        }
        let mut Reported = BTreeMap::new();
        for Summary in self.Store.BoundJobs().await? {
            if let Err(Error) = self.Adopt(&Summary).await {
                eprintln!(
                    "Job {} remains unresolved during adoption: {}",
                    Summary.Id, Error.Code
                );
                Reported.insert(Summary.Id, Error.Code);
            }
        }
        self.StartReadoption(Reported);
        Ok(())
    }

    /// Resumes following one unresolved bound Job once its executor reaches the
    /// execution again, or confirms that the execution has ended.
    async fn Adopt(self: &Arc<Self>, Summary: &JobSummary) -> Result<()> {
        let (Job, Context) = self.BoundContext(&Summary.SessionId, &Summary.Id).await?;
        let Entry = self.RegisteredForJob(&Job).await?;
        self.CheckSandboxJob(&Context.Session, Entry).await?;
        if !Entry.Executor.Recoverable()
            || Entry.Executor.Specification().ImplementationDigest != Job.Preview.Job.ExecutorDigest
        {
            return Err(Fault::New(
                "Job.Adoption",
                "Recorded executor cannot adopt this execution",
            ));
        }
        match Bounded(Entry.Executor.Observe(&Context, "0")).await {
            Ok(_) => {}
            Err(Error) if Entry.Executor.Ended(&Error) => {}
            Err(Error) => return Err(Error),
        }
        let _Gate = self.Gate.lock().await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Job.Adoption", "The Host is stopping"));
        }
        let Job = self.Store.AdoptJob(&Summary.SessionId, &Summary.Id).await?;
        let Class = self.Store.JobClass(&Summary.SessionId, &Summary.Id).await?;
        self.Schedule(Context.Session, Job, Class).await;
        Ok(())
    }

    /// Retries adoption while unresolved bound Jobs remain: their owner may
    /// come back after the Host started, such as a device that reconnects.
    /// A fault is reported once for each Job and code.
    fn StartReadoption(self: &Arc<Self>, mut Reported: BTreeMap<String, String>) {
        let Manager = self.clone();
        self.Tasks.spawn(async move {
            let mut Ticks = tokio::time::interval_at(
                tokio::time::Instant::now() + ReadoptionPeriod,
                ReadoptionPeriod,
            );
            Ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased;
                    _ = Manager.Shutdown.cancelled() => break,
                    _ = Ticks.tick() => {}
                    _ = Manager.Readopt.notified() => {}
                }
                let Unresolved = match Manager.Store.BoundJobs().await {
                    Ok(Jobs) => Jobs,
                    Err(Error) => {
                        eprintln!("Unresolved Job scan failed: {}", Error.Code);
                        continue;
                    }
                };
                Reported.retain(|Id, _| Unresolved.iter().any(|Job| &Job.Id == Id));
                for Summary in Unresolved {
                    if Manager.Controls.lock().await.contains_key(&Summary.Id) {
                        continue;
                    }
                    match Manager.Adopt(&Summary).await {
                        Ok(()) => {
                            Reported.remove(&Summary.Id);
                            eprintln!("Job {} adopted", Summary.Id);
                        }
                        Err(Error) => {
                            if Reported.get(&Summary.Id) != Some(&Error.Code) {
                                eprintln!(
                                    "Job {} remains unresolved during adoption: {}",
                                    Summary.Id, Error.Code
                                );
                                Reported.insert(Summary.Id.clone(), Error.Code.clone());
                            }
                        }
                    }
                }
            }
        });
    }

    pub async fn Observe(&self, Session: &str, Id: &str, After: &str) -> Result<JobObservation> {
        let (Job, Context) = self.BoundContext(Session, Id).await?;
        let Entry = self.RegisteredForJob(&Job).await?;
        self.CheckSandboxJob(&Context.Session, Entry).await?;
        let Observation = Bounded(Entry.Executor.Observe(&Context, After)).await?;
        ValidateDocument("JobObservation", &json!(Observation))
            .map_err(|Error| Fault::New("Job.Observation", Error))?;
        if serde_json::to_vec(&Observation)
            .map_err(|Error| Fault::New("Job.Observation", Error.to_string()))?
            .len()
            > LimitJobObservationBytes as usize
        {
            return Err(Fault::New(
                "Job.Observation",
                "Observation exceeds its limit",
            ));
        }
        Ok(Observation)
    }

    pub async fn PrepareInteraction(
        &self,
        Session: &str,
        Id: &str,
        Request: &JobInteractionRequest,
    ) -> Result<ToolPreview> {
        ValidateDocument("JobInteractionRequest", &json!(Request))
            .map_err(|Error| Fault::New("Job.Input", Error))?;
        if serde_json::to_vec(Request)
            .map_err(|Error| Fault::New("Job.Input", Error.to_string()))?
            .len()
            > LimitJobInteractionBytes as usize
        {
            return Err(Fault::New("Job.Input", "Interaction exceeds its limit"));
        }
        let (Job, Context) = self.BoundContext(Session, Id).await?;
        let Entry = self.RegisteredForJob(&Job).await?;
        self.CheckSandboxJob(&Context.Session, Entry).await?;
        Entry.Executor.ValidateInteraction(&Request.Operation)?;
        let Binding = Context
            .Binding
            .ok_or_else(|| Fault::New("Job.BindingMissing", "Job has no execution binding"))?;
        let Plan = JobInteractionPlan {
            JobId: Id.into(),
            BindingDigest: Digest(
                &ArmillaryServerPorts::StableJson::ToVec(&json!(Binding)).expect("JSON"),
            ),
            Request: Request.clone(),
        };
        Ok(ToolPreview::JobInteraction(JobInteractionToolPreview {
            Kind: "JobInteraction".into(),
            Digest: Digest(&ArmillaryServerPorts::StableJson::ToVec(&json!(Plan)).expect("JSON")),
            JobInteraction: Plan,
        }))
    }

    pub async fn InteractPrepared(
        &self,
        Session: &str,
        Id: &str,
        Actor: &str,
        Request: &JobInteractionRequest,
        Preview: &ToolPreview,
    ) -> Result<JobInteractionReceipt> {
        self.InteractOrigin(Session, Id, Request, Preview, Origin::Operator(Actor))
            .await
    }

    pub(super) async fn InteractTool(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: &ToolPreview,
    ) -> Result<ToolResult> {
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let (Id, Request) = Arguments(Call)?;
        let Direct = ExecutionActor::Run(RunActor {
            Kind: "Run".into(),
            RunId: Context.RunId.clone(),
            CallId: Call.Id.clone(),
        });
        let Receipt = ArmillaryStore::WithCommandActor(
            Direct,
            self.InteractOrigin(
                &Context.SessionId,
                &Id,
                &Request,
                Preview,
                Origin::Tool(Context, Call),
            ),
        )
        .await?;
        Ok(ArmillaryServerPorts::JobInteractionResult(Call, Receipt))
    }

    async fn InteractOrigin(
        &self,
        Session: &str,
        Id: &str,
        Request: &JobInteractionRequest,
        Preview: &ToolPreview,
        Origin: Origin<'_>,
    ) -> Result<JobInteractionReceipt> {
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Job.Stopping", "Job owner is stopping"));
        }
        let (Actor, Tool) = match Origin {
            Origin::Operator(Actor) => (Actor.to_owned(), None),
            Origin::Tool(Context, Call) => (
                format!("run:{}:{}", Context.RunId, Call.Id),
                Some((Context, Call)),
            ),
        };
        ArmillaryServerPorts::ValidatePreview(Preview)?;
        if &self.PrepareInteraction(Session, Id, Request).await? != Preview {
            return Err(Fault::New(
                "Job.PreviewChanged",
                "Interaction differs from approved intent",
            ));
        }
        let ToolPreview::JobInteraction(Prepared) = Preview else {
            return Err(Fault::New("Job.Preview", "Expected interaction preview"));
        };
        if let Some(Receipt) = self
            .Store
            .BeginJobInteraction(Session, &Actor, Prepared)
            .await?
        {
            return Ok(Receipt);
        }
        let (Job, Context) = self.BoundContext(Session, Id).await?;
        let Entry = self.RegisteredForJob(&Job).await?;
        self.CheckSandboxJob(&Context.Session, Entry).await?;
        let Value = Bounded(Entry.Executor.Interact(&Context, Request)).await?;
        let Receipt = JobInteractionReceipt {
            Preview: Preview.clone(),
            Value,
        };
        self.Store
            .FinishJobInteraction(&Actor, &Receipt, Tool)
            .await?;
        Ok(Receipt)
    }

    pub(super) fn InteractionSpec(
        &self,
        Description: &str,
        ImplementationDigest: &str,
    ) -> ToolSpec {
        let Schema: Value =
            serde_json::from_str(ArmillaryProtocol::ProtocolSchema).expect("Protocol schema");
        ToolSpec {
            Freeform: None,
            Name: "InteractJob".into(),
            Description: Description.into(),
            InputSchema: json!({"type":"object","properties":{"JobId":{"type":"string","minLength":1,"maxLength":128},"Request":Schema["$defs"]["JobInteractionRequest"]},"required":["JobId","Request"],"additionalProperties":false}),
            OutputSchema: json!({"type":"object"}),
            SideEffect: SideEffect::Reconcile,
            ImplementationDigest: ImplementationDigest.into(),
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::AlwaysApproved(
                "Job.Interact",
                "Permission.JobApproval",
                ToolScope::Main,
            ),
        }
    }
}
