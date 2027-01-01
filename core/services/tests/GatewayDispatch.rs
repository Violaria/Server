use ArmillaryDrivers::{HttpTransport, ModelDriver, ModelDrivers, Recipes};
use ArmillaryGateway::{Dispatch::ModelPhase, RouteAdmission::*, *};
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Control, Digest, EventSink,
    Gateway::{
        Dispatch::{ModelDispatch, ModelRequestCheck},
        GatewayConfigurationStore,
        Ledger::*,
    },
    ModelOutput, Result, RunJournal, SamplingJournal, SamplingKind, SamplingReservation,
    SessionContext, TextMessage, ToolSpec,
};
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(Default)]
struct Native {
    Calls: AtomicUsize,
    Bodies: Mutex<Vec<Value>>,
}
impl Native {
    fn Render(
        &self,
        Context: &ArmillaryServerPorts::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<Recipes::EffectiveRequest> {
        Recipes::Resolve(
            &self.Manifest(),
            Context.Instance,
            Context.Binding,
            Context.Controls,
            |Plan| Plan.Finish(&Default::default(), json!({}), vec![]),
        )?
        .Finish(
            json!({"model":Context.Binding.ProviderModel,"messages":Messages,"tools":Tools}),
            &[],
            Recipes::OutputBudget {
                Pointer: "/max_tokens",
                Maximum: Context.Binding.MaxOutputTokens,
                Remaining,
            },
        )
    }
}
#[async_trait]
impl ModelDriver for Native {
    fn NativeFormats(&self) -> &'static [&'static str] {
        &["Fixture.Native"]
    }
    fn Manifest(&self) -> DriverManifest {
        serde_json::from_value(json!({"Id":"native","Version":"1.0.0","Protocol":"fixtureNative","Capabilities":["Chat"],"RemoteCancellation":false,"ModelRecipes":{"Version":"1","Profiles":["Agent"]}})).unwrap()
    }
    fn ImplementationDigest(&self) -> String {
        Digest(b"native")
    }
    fn ValidateInstance(&self, _: &BackendInstance) -> Result<()> {
        Ok(())
    }
    fn ValidateBinding(&self, _: &BackendInstance, _: &ModelBinding) -> Result<()> {
        Ok(())
    }
    fn Preflight(
        &self,
        Context: &ArmillaryServerPorts::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ModelRequestCheck> {
        let Request = self.Render(Context, Messages, Tools, Remaining)?;
        Ok(ModelRequestCheck {
            RequestedTier: None,
            SequenceOutputTokens: None,
            Digest: ArmillaryServerPorts::StableJson::Digest(
                &json!({"Body":Request.Body,"Headers":Request.Headers,"Query":Request.Query,"betas":Request.Betas}),
            ),
            OutputTokens: Request.Body["max_tokens"].as_u64().unwrap(),
        })
    }
    async fn Probe(&self, _: &BackendInstance) -> Result<Value> {
        Ok(json!({}))
    }
    async fn Measure(
        &self,
        Context: &ArmillaryServerPorts::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ContextMeasurement> {
        self.Bodies
            .lock()
            .unwrap()
            .push(self.Render(Context, Messages, Tools, Remaining)?.Body);
        let mut Measured = ArmillaryServerPorts::Context::Measurement(
            Context.Binding,
            "Utf8Estimate",
            10,
            None,
            Remaining,
        )?;
        if Context.Binding.ProviderModel == "wrong-measurement" {
            Measured.Binding.Id = "another".into();
        }
        Ok(Measured)
    }
    async fn Infer(
        &self,
        Context: &ArmillaryServerPorts::InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        EventSink: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.Calls.fetch_add(1, Ordering::SeqCst);
        self.Bodies
            .lock()
            .unwrap()
            .push(self.Render(Context, Messages, Tools, Remaining)?.Body);
        EventSink
            .Emit("Model.Text", json!({"Text":"answer"}))
            .await?;
        if Context.Binding.ProviderModel == "rate-report" {
            EventSink.Usage(&serde_json::from_value(json!({"Quantities":[{"Metric":"Output","Unit":"Token","Quantity":"2","Provenance":"Reported"}]})).unwrap()).await?;
        }
        if Context.Binding.ProviderModel == "hang" {
            std::future::pending::<()>().await;
        }
        Ok(ModelOutput {
            Message: TextMessage("Assistant", "answer"),
            OutputTokens: 2,
        })
    }
}
fn Policy() -> GatewayPolicy {
    serde_json::from_value(json!({"Id":"local","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":100,"MaxQueued":8})).unwrap()
}
fn Requirements() -> GatewayNativeRequirements {
    serde_json::from_value(json!({"Capabilities":["Chat"],"Profiles":["Agent"],"ContinuationFormats":[],"MinimumContextTokens":100})).unwrap()
}
fn Target(Id: &str, Model: &str) -> GatewayFrozenModelTarget {
    serde_json::from_value(json!({"Id":Id,"Kind":"Model","Model":{"Instance":{"Id":Id,"Revision":1,"Driver":"native","Endpoint":"http://127.0.0.1:1","ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{}},"Binding":{"Id":Id,"Revision":1,"Instance":{"Id":Id,"Revision":1},"ProviderModel":Model,"ContextTokens":4096,"MaxOutputTokens":64,"Capabilities":["Chat"],"Parameters":{"max_tokens":3,"future_vendor_field":{"levels":[1,2,3]}},"Recipe":{"Version":"1","Profile":"Agent","RunOverridePaths":["/temperature"]}}},"InstancePolicy":{"Id":Id,"Revision":1,"Instance":{"Id":Id,"Revision":1},"Enabled":true},"DriverDigest":Digest(b"native")})).unwrap()
}
/// Point a target at the vLLM Chat Completions API.
fn VllmTarget(Target: &mut GatewayFrozenModelTarget, Drivers: &ModelDrivers) {
    NativeTarget(Target, Drivers, "vLLM");
}
/// Point a target at a built-in Chat Completions API in its native configuration:
/// an explicit context meter on the instance and an `agent` Recipe on the binding.
fn NativeTarget(Target: &mut GatewayFrozenModelTarget, Drivers: &ModelDrivers, Driver: &str) {
    Target.Model.Instance.Driver = Driver.into();
    Target.Model.Instance.Parameters = json!({"ContextMeter":"Utf8Estimate"});
    Target.Model.Binding.Capabilities = vec!["Chat".into(), "Tools".into(), "Reasoning".into()];
    Target.Model.Binding.Parameters = json!({});
    Target.Model.Binding.Recipe =
        Some(serde_json::from_value(json!({"Version":"1","Profile":"Agent"})).unwrap());
    Target.DriverDigest = Drivers.ImplementationDigest(Driver).unwrap().into();
}
fn Publish(Kind: &str, Value: Value) -> GatewayPublishRequest {
    serde_json::from_value(json!({"OperationId":format!("{}-{}",Kind,Value["Id"].as_str().unwrap()),"ExpectedRevision":0,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap()
}
async fn Fixture() -> (
    tempfile::TempDir,
    Store,
    SessionContext,
    Arc<ModelDrivers>,
    Arc<Native>,
) {
    FixtureWith(|_| {}).await
}
async fn FixtureWith(
    Configure: impl FnOnce(&mut SessionSnapshot),
) -> (
    tempfile::TempDir,
    Store,
    SessionContext,
    Arc<ModelDrivers>,
    Arc<Native>,
) {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Configure(&mut Snapshot);
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "Run",
            &serde_json::from_value(json!({"Input":"hello"})).unwrap(),
        )
        .await
        .unwrap();
    Store
        .Journal("s", &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        SessionId: "s".into(),
        WorkspaceId: "w".into(),
        RunId: Run.Id,
        ModelControls: None,
        Snapshot,
        Control: Arc::new(Control::default()),
    };
    let Native = Arc::new(Native::default());
    let Drivers = Arc::new(NativeDrivers(&Store, BTreeMap::new(), Some(Native.clone())));
    (Dir, Store, Context, Drivers, Native)
}
/// Built-in provider APIs over `secrets`, with their continuations kept in `store`.
fn NativeDrivers(
    Store: &Store,
    Secrets: BTreeMap<String, std::path::PathBuf>,
    FixtureDriver: Option<Arc<Native>>,
) -> ModelDrivers {
    let Transport = Arc::new(HttpTransport::New(Secrets).unwrap());
    let Responses = Arc::new(ArmillaryServerPorts::Native::NativeResponses::New(
        Arc::new(Store.clone()),
    ));
    let mut Drivers = ArmillaryDrivers::Native::BuiltIn(&Transport, &Responses);
    Drivers.extend(FixtureDriver.map(|Driver| Driver as Arc<dyn ModelDriver>));
    ModelDrivers::New(Transport, Drivers).unwrap()
}
async fn PersistTarget(
    Store: &Store,
    Target: &GatewayFrozenModelTarget,
    Policy: &GatewayPolicy,
    Requirements: &GatewayNativeRequirements,
) {
    Store
        .PublishConfig("Instances", 0, json!(Target.Model.Instance))
        .await
        .unwrap();
    Store
        .PublishConfig("Bindings", 0, json!(Target.Model.Binding))
        .await
        .unwrap();
    Store
        .PublishGatewayConfiguration(&Publish("InstancePolicies", json!(Target.InstancePolicy)))
        .await
        .unwrap();
    PublishModelRoute(
        Store,
        &Target.Model.Binding.Id,
        Target,
        Policy,
        Requirements,
    )
    .await;
}
async fn PublishModelRoute(
    Store: &Store,
    RouteId: &str,
    Target: &GatewayFrozenModelTarget,
    Policy: &GatewayPolicy,
    Requirements: &GatewayNativeRequirements,
) {
    Store
        .PublishGatewayConfiguration(&Publish("Policies", json!(Policy)))
        .await
        .unwrap();
    let Id = &Target.Id;
    Store.PublishGatewayConfiguration(&Publish("Routes", json!({
        "Id":RouteId, "Revision":1, "Enabled":true, "Aliases":[], "Strategy":"Priority",
        "Policy":{"Id":Policy.Id}, "Requirements":Requirements,
        "Candidates":[{"Id":Id, "Target":{"Kind":"Model","Reference":{"Id":Target.Model.Binding.Id, "Revision":Target.Model.Binding.Revision}}, "Priority":0, "Weight":1}]
    }))).await.unwrap();
}

async fn FixtureRoute(
    Store: &Store,
    Prepared: &PreparedModel,
    RouteId: &str,
) -> GatewayRouteSnapshot {
    let Identity = Prepared.Target();
    let (Kind, Reference) = ArmillaryServerPorts::Gateway::TargetVersion(&Identity.Target);
    let Route = Store.GatewayRouteNamed(RouteId).await.unwrap();
    let GatewayConfiguration::Policies(Config) = Store
        .ResolvedGatewayConfiguration("Policies", &Route.Policy)
        .await
        .unwrap()
    else {
        panic!("expected the fixture route policy")
    };
    let Candidate = Route.Candidates[0].Id.clone();
    let Target = GatewayFrozenModelTarget {
        Id: Candidate.clone(),
        Kind: "Model".into(),
        Model: ResolvedModel {
            Binding: serde_json::from_value(
                Store
                    .Config(Kind, &Reference.Id, Reference.Revision)
                    .await
                    .unwrap(),
            )
            .unwrap(),
            Instance: serde_json::from_value(
                Store
                    .Config(
                        "Instances",
                        &Identity.Instance.Id,
                        Identity.Instance.Revision,
                    )
                    .await
                    .unwrap(),
            )
            .unwrap(),
        },
        InstancePolicy: Store
            .GatewayInstancePolicy(&Identity.Instance.Id)
            .await
            .unwrap()
            .unwrap(),
        DriverDigest: Identity.DriverDigest.clone(),
    };
    GatewayRouteSnapshot {
        Route,
        Policy: Config.Value,
        Targets: vec![GatewayFrozenTarget::Model(Target)],
    }
}
async fn FixtureAdmission(
    Store: &Store,
    Prepared: &PreparedModel,
    Snapshot: GatewayRouteSnapshot,
    Intent: GatewayCallIntent,
    Estimates: Vec<QuotaEstimate>,
    Tokens: Option<u64>,
) -> GatewayAttempt {
    AdmitWithReservation(
        Store,
        Prepared,
        Snapshot,
        Intent,
        Estimates,
        Tokens.map(|Tokens| ExecutionReservation::ReserveRun {
            Kind: SamplingKind::Main,
            Tokens,
        }),
    )
    .await
}
async fn AdmitWithReservation(
    Store: &Store,
    Prepared: &PreparedModel,
    Snapshot: GatewayRouteSnapshot,
    Intent: GatewayCallIntent,
    Estimates: Vec<QuotaEstimate>,
    Execution: Option<ExecutionReservation>,
) -> GatewayAttempt {
    let Candidate = Snapshot.Route.Candidates[0].Id.clone();
    let AttemptId = format!("attempt:{}", Intent.CallId);
    let NowUnixMs = Intent.CreatedAtUnixMs;
    PrepareRoutedCall(
        Store,
        &CallSpec {
            Intent,
            SelectionId: None,
            Route: Some(Snapshot),
            FixedTarget: None,
        },
        RoutedAdmission {
            Bound: None,
            AttemptId: &AttemptId,
            Candidates: &[CandidateAdmission {
                Id: Candidate.clone(),
                Rejection: None,
            }],
            Estimates,
            Execution,
            NowUnixMs,
            EffectiveRequestDigests: BTreeMap::from([(
                Candidate,
                Prepared.EffectiveRequestDigest().into(),
            )]),
        },
    )
    .await
    .unwrap()
}
fn RunIntent(
    Context: &SessionContext,
    Prepared: &PreparedModel,
    Id: &str,
    Purpose: GatewayPurpose,
) -> GatewayCallIntent {
    GatewayCallIntent {
        ExecutionFence: None,
        CallId: Id.into(),
        Owner: GatewayCallOwner::Run(GatewayRunOwner {
            Kind: "Run".into(),
            SessionId: Context.SessionId.clone(),
            RunId: Context.RunId.clone(),
            AgentExecutionId: None,
        }),
        Consumer: "main".into(),
        Purpose,
        RequestDigest: Prepared.RequestDigest().into(),
        CreatedAtUnixMs: 1000,
    }
}
async fn AdmitAttempt(
    Store: &Store,
    Context: &SessionContext,
    Prepared: &PreparedModel,
    Id: &str,
    Purpose: GatewayPurpose,
    Tokens: Option<u64>,
) -> GatewayAttempt {
    let (_, Binding) = ArmillaryServerPorts::Gateway::TargetVersion(&Prepared.Target().Target);
    FixtureAdmission(
        Store,
        Prepared,
        FixtureRoute(Store, Prepared, &Binding.Id).await,
        RunIntent(Context, Prepared, Id, Purpose),
        vec![],
        Tokens,
    )
    .await
}
struct Events {
    Store: Store,
    Attempt: String,
}
#[async_trait]
impl EventSink for Events {
    async fn Emit(&self, Kind: &str, _: Value) -> Result<()> {
        if Kind.starts_with("Model.") {
            assert_eq!(
                self.Store.GatewayAttempt(&self.Attempt).await?.State,
                GatewayAttemptState::Streaming
            );
        }
        Ok(())
    }
}
#[tokio::test]
async fn NativeRenderIsSharedByMeasurementAndGenerationAndJournalCommitsOnce() {
    let (_Dir, Store, Context, Drivers, Native) = Fixture().await;
    let Target = Target("a", "brain");
    PersistTarget(&Store, &Target, &Policy(), &Requirements()).await;
    let Messages = [TextMessage("User", "hello")];
    let Prepared = PreparedModel::Admit(
        Drivers.clone(),
        &Target,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &Messages,
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    assert_eq!(Prepared.OutputTokens(), 3);
    let Attempt = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "Generate",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    assert!(
        matches!(Prepared.Grant(Arc::new(Store.clone()),&Attempt.AttemptId,ModelPhase::Generate).await,Err(Error) if Error.Code=="Gateway.MeasurementRequired")
    );
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "Measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    let Measured = Prepared.Measure(Grant).await.unwrap();
    assert_eq!(Measured.ReservedOutputTokens, 3);
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Attempt.AttemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let Output = tokio::time::timeout(
        Duration::from_secs(2),
        Prepared.Generate(
            Grant,
            &Events {
                Store: Store.clone(),
                Attempt: Attempt.AttemptId.clone(),
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        Store
            .GatewayResponse(&Attempt.AttemptId)
            .await
            .unwrap()
            .is_some()
    );
    let Sample = SamplingReservation {
        Id: Attempt.AttemptId.clone(),
        Tokens: 3,
    };
    let Journal = Store.Journal("s", &Context.RunId);
    Journal.CommitSampling(&Sample, &Output).await.unwrap();
    Journal.CommitSampling(&Sample, &Output).await.unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 2);
    assert_eq!(Native.Calls.load(Ordering::SeqCst), 1);
    assert!(
        matches!(Prepared.Grant(Arc::new(Store.clone()),&Attempt.AttemptId,ModelPhase::Generate).await,Err(Error) if Error.Code=="Gateway.ReplayRequired")
    );
    let Bodies = Native.Bodies.lock().unwrap();
    assert_eq!(Bodies[0], Bodies[1]);
    assert_eq!(Bodies[1]["future_vendor_field"]["levels"], json!([1, 2, 3]));
}
#[tokio::test]
async fn AKeptReadingServesOnlyItsExactTargetAndRequest() {
    let (_Dir, Store, Context, Drivers, Native) = Fixture().await;
    let Targets = [Target("a", "brain"), Target("b", "other")];
    for Target in &Targets {
        PersistTarget(&Store, Target, &Policy(), &Requirements()).await;
    }
    let Hello = TextMessage("User", "hello");
    let Prepare = |Target: &GatewayFrozenModelTarget, Message: &Message| {
        PreparedModel::Admit(
            Drivers.clone(),
            Target,
            &Policy(),
            &Requirements(),
            ModelInput {
                Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
                Messages: std::slice::from_ref(Message),
                Tools: &[],
                Remaining: 20,
            },
        )
        .unwrap()
    };
    let Prepared = Prepare(&Targets[0], &Hello);
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "Measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    let Kept = ArmillaryServerPorts::Context::Reading {
        Target: Prepared.Target().clone(),
        EffectiveRequestDigest: Prepared.EffectiveRequestDigest().into(),
        Measurement: Prepared.Measure(Grant).await.unwrap(),
    };
    let Same = Prepare(&Targets[0], &Hello);
    let Attempt = AdmitAttempt(
        &Store,
        &Context,
        &Same,
        "Generate",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    for Other in [
        Prepare(&Targets[0], &TextMessage("User", "changed")),
        Prepare(&Targets[1], &Hello),
    ] {
        assert!(!Other.AcceptReading(&Kept).unwrap());
    }
    let mut Altered = Kept.clone();
    Altered.Measurement.InputTokens += 1;
    assert_eq!(
        Same.AcceptReading(&Altered).unwrap_err().Code,
        "Gateway.MeasurementMismatch"
    );
    let Generate = || {
        Same.Grant(
            Arc::new(Store.clone()),
            &Attempt.AttemptId,
            ModelPhase::Generate,
        )
    };
    assert!(matches!(Generate().await, Err(Error) if Error.Code == "Gateway.MeasurementRequired"));
    assert!(Same.AcceptReading(&Kept).unwrap());
    assert!(Generate().await.is_ok());
    assert_eq!(Native.Bodies.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn EveryCandidateChecksNativeParametersProfilesAndContext() {
    let (_Dir, _Store, Context, Drivers, _Native) = Fixture().await;
    let mut Targets = vec![];
    for (Id, Change) in [("good", 0), ("profile", 2), ("small", 3), ("identity", 4)] {
        let mut Target = Target(Id, "brain");
        match Change {
            2 => Target.Model.Binding.Recipe.as_mut().unwrap().Profile = "other".into(),
            3 => Target.Model.Binding.ContextTokens = 99,
            4 => {
                Target
                    .Model
                    .Binding
                    .Parameters
                    .as_object_mut()
                    .unwrap()
                    .insert("model".into(), json!("injected"));
            }
            _ => {}
        }
        Targets.push(GatewayFrozenTarget::Model(Target));
    }
    let Route:GatewayRoute=serde_json::from_value(json!({"Id":"main","Revision":1,"Enabled":true,"Aliases":[],"Strategy":"RoundRobin","Policy":{"Id":"local","Revision":1},"Requirements":Requirements(),"Candidates":Targets.iter().map(|Target|json!({"Id":TargetId(Target),"Target":TargetIdentity(Target).Target,"Priority":0,"Weight":1})).collect::<Vec<_>>()})).unwrap();
    let Snapshot = GatewayRouteSnapshot {
        Route,
        Policy: Policy(),
        Targets,
    };
    let Pool = AdmitModelRoute(
        Drivers,
        &Snapshot,
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    assert_eq!(Pool.Prepared.len(), 1);
    assert_eq!(
        Pool.Admissions
            .iter()
            .map(|Admission| Admission.Rejection.clone())
            .collect::<Vec<_>>(),
        vec![
            None,
            Some(GatewayRejection::NativeProfile),
            Some(GatewayRejection::Context),
            Some(GatewayRejection::Parameters)
        ]
    );
    let Selected = SelectTarget(
        &Snapshot,
        &Pool.Admissions,
        DecisionContext {
            CallId: "Call",
            AttemptId: "attempt",
            Consumer: "main",
            Ordinal: 9,
            NowUnixMs: 1000,
        },
    )
    .unwrap();
    assert_eq!(Selected.Target.Instance.Id, "good");
}
#[tokio::test]
async fn LogicalInputStaysSameAcrossTargetsButEffectiveIdentityDoesNot() {
    let (_Dir, _Store, Context, Drivers, _) = Fixture().await;
    let FirstTarget = Target("a", "brain-one");
    let SecondTarget = Target("b", "brain-two");
    let Attempt = PreparedModel::Admit(
        Drivers.clone(),
        &FirstTarget,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let SecondPrepared = PreparedModel::Admit(
        Drivers,
        &SecondTarget,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    assert_eq!(Attempt.RequestDigest(), SecondPrepared.RequestDigest());
    assert_ne!(
        Attempt.EffectiveRequestDigest(),
        SecondPrepared.EffectiveRequestDigest()
    );
}

#[tokio::test]
async fn DurableRotationBindsTheSelectedNativeRequestAndItsMeasurement() {
    let (_Dir, Store, Context, Drivers, Native) = Fixture().await;
    let Targets = vec![Target("a", "brain-one"), Target("b", "brain-two")];
    for Target in &Targets {
        PersistTarget(&Store, Target, &Policy(), &Requirements()).await;
    }
    let Targets: Vec<_> = Targets
        .into_iter()
        .map(GatewayFrozenTarget::Model)
        .collect();
    let Route: GatewayRoute = serde_json::from_value(json!({"Id":"main","Revision":1,"Enabled":true,"Aliases":[],"Strategy":"RoundRobin","Policy":{"Id":"local","Revision":1},"Requirements":Requirements(),"Candidates":Targets.iter().map(|Target|json!({"Id":TargetId(Target),"Target":TargetIdentity(Target).Target,"Priority":0,"Weight":1})).collect::<Vec<_>>()})).unwrap();
    Store
        .PublishGatewayConfiguration(&Publish("Routes", json!(Route)))
        .await
        .unwrap();
    let Snapshot = GatewayRouteSnapshot {
        Route,
        Policy: Policy(),
        Targets,
    };
    let Pool = AdmitModelRoute(
        Drivers.clone(),
        &Snapshot,
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    for (Index, Selected) in ["a", "b"].into_iter().enumerate() {
        let Prepared = &Pool.Prepared[Selected];
        let CallId = format!("routed-{Index}");
        let Call = CallSpec {
            SelectionId: None,
            Intent: GatewayCallIntent {
                ExecutionFence: None,
                CallId: CallId.clone(),
                Owner: GatewayCallOwner::Run(GatewayRunOwner {
                    Kind: "Run".into(),
                    SessionId: Context.SessionId.clone(),
                    RunId: Context.RunId.clone(),
                    AgentExecutionId: None,
                }),
                Consumer: "main".into(),
                Purpose: GatewayPurpose::Generate,
                RequestDigest: Prepared.RequestDigest().into(),
                CreatedAtUnixMs: 1000,
            },
            Route: Some(Snapshot.clone()),
            FixedTarget: None,
        };
        let AttemptId = format!("attempt:{CallId}");
        let Attempt = PrepareRoutedCall(
            &Store,
            &Call,
            RoutedAdmission {
                Bound: None,
                AttemptId: &AttemptId,
                Candidates: &Pool.Admissions,
                Estimates: vec![],
                Execution: Some(ExecutionReservation::ReserveRun {
                    Kind: SamplingKind::Main,
                    Tokens: 3,
                }),
                NowUnixMs: 1000,
                EffectiveRequestDigests: Pool.EffectiveRequestDigests(),
            },
        )
        .await
        .unwrap();
        assert_eq!(Attempt.Decision.Target.Instance.Id, Selected);
        assert_eq!(
            Attempt.EffectiveRequestDigest.as_deref(),
            Some(Prepared.EffectiveRequestDigest())
        );
        // Selection is frozen first; measurement is attributed to that exact request.
        let Measured = AdmitAttempt(
            &Store,
            &Context,
            Prepared,
            &format!("measure-routed-{Index}"),
            GatewayPurpose::Measure,
            None,
        )
        .await;
        let Grant = Prepared
            .Grant(
                Arc::new(Store.clone()),
                &Measured.AttemptId,
                ModelPhase::Measure,
            )
            .await
            .unwrap();
        Prepared.Measure(Grant).await.unwrap();
        if Index == 0 {
            let mut Altered = Policy();
            Altered.Id = "alternate".into();
            Altered.MaxQueueMs += 1;
            let GatewayFrozenTarget::Model(Target) = &Snapshot.Targets[0] else {
                panic!()
            };
            let Changed = PreparedModel::Admit(
                Drivers.clone(),
                Target,
                &Altered,
                &Requirements(),
                ModelInput {
                    Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
                    Messages: &[],
                    Tools: &[],
                    Remaining: 20,
                },
            )
            .unwrap();
            PublishModelRoute(&Store, "alternate", Target, &Altered, &Requirements()).await;
            let Admitted = FixtureAdmission(
                &Store,
                &Changed,
                FixtureRoute(&Store, &Changed, "alternate").await,
                RunIntent(
                    &Context,
                    &Changed,
                    "changed-measure",
                    GatewayPurpose::Measure,
                ),
                vec![],
                None,
            )
            .await;
            let Grant = Changed
                .Grant(
                    Arc::new(Store.clone()),
                    &Admitted.AttemptId,
                    ModelPhase::Measure,
                )
                .await
                .unwrap();
            Changed.Measure(Grant).await.unwrap();
            assert!(
                Changed
                    .Grant(Arc::new(Store.clone()), &AttemptId, ModelPhase::Generate)
                    .await
                    .is_err()
            );
            assert_eq!(
                Store.GatewayAttempt(&AttemptId).await.unwrap().State,
                GatewayAttemptState::Prepared
            );
        }
        let Grant = Prepared
            .Grant(Arc::new(Store.clone()), &AttemptId, ModelPhase::Generate)
            .await
            .unwrap();
        let Output = Prepared
            .Generate(
                Grant,
                &Events {
                    Store: Store.clone(),
                    Attempt: AttemptId.clone(),
                },
            )
            .await
            .unwrap();
        Store
            .Journal("s", &Context.RunId)
            .CommitSampling(
                &SamplingReservation {
                    Id: AttemptId,
                    Tokens: 3,
                },
                &Output,
            )
            .await
            .unwrap();
    }
    assert_eq!(Native.Calls.load(Ordering::SeqCst), 2);
    let Bodies = Native.Bodies.lock().unwrap();
    assert_eq!(Bodies[0], Bodies[2]);
    assert_eq!(Bodies[3], Bodies[4]);
    assert_ne!(Bodies[2]["model"], Bodies[4]["model"]);
}

#[tokio::test]
async fn CancellationAfterSendIsUncertainAndRestartNeverResendsIt() {
    let (Dir, Store, Context, Drivers, Native) = Fixture().await;
    let Target = Target("a", "hang");
    PersistTarget(&Store, &Target, &Policy(), &Requirements()).await;
    let Prepared = PreparedModel::Admit(
        Drivers.clone(),
        &Target,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "cancel-measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    Prepared.Measure(Grant).await.unwrap();
    let Attempt = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "cancel-generate",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Attempt.AttemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let Events = Events {
        Store: Store.clone(),
        Attempt: Attempt.AttemptId.clone(),
    };
    let Cancel = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            while Native.Calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        Context.Control.Cancel.cancel();
    };
    let (Result, ()) = tokio::join!(Prepared.Generate(Grant, &Events), Cancel);
    assert_eq!(Result.unwrap_err().Code, "Run.Cancelled");
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Uncertain
    );
    drop(Events);
    drop(Store);
    let Reopened = Store::Open(Dir.path()).await.unwrap();
    Reopened.RecoverGatewayAttempts(2000).await.unwrap();
    assert!(
        matches!(Prepared.Grant(Arc::new(Reopened), &Attempt.AttemptId, ModelPhase::Generate).await, Err(Error) if Error.Code == "Gateway.ReplayRequired")
    );
    assert_eq!(Native.Calls.load(Ordering::SeqCst), 1);
    let Free = tokio_util::sync::CancellationToken::new();
    tokio::time::timeout(
        Duration::from_secs(1),
        Drivers.Transport.Scheduler.Acquire("gpu", 1, &Free),
    )
    .await
    .unwrap()
    .unwrap();
}
#[tokio::test]
async fn WrongMeasurementTargetAndInsufficientExecutionReservationCannotGenerate() {
    let (_Dir, Store, Context, Drivers, Native) = Fixture().await;
    let WrongMeasurementTarget = Target("bad", "wrong-measurement");
    PersistTarget(&Store, &WrongMeasurementTarget, &Policy(), &Requirements()).await;
    let Prepared = PreparedModel::Admit(
        Drivers.clone(),
        &WrongMeasurementTarget,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "measure-wrong",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    assert_eq!(
        Prepared.Measure(Grant).await.unwrap_err().Code,
        "Gateway.MeasurementMismatch"
    );
    let Target = Target("good", "brain");
    PersistTarget(&Store, &Target, &Policy(), &Requirements()).await;
    let Prepared = PreparedModel::Admit(
        Drivers,
        &Target,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "measure-good",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    Prepared.Measure(Grant).await.unwrap();
    let Attempt = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "insufficient",
        GatewayPurpose::Generate,
        Some(1),
    )
    .await;
    assert!(
        matches!(Prepared.Grant(Arc::new(Store.clone()),&Attempt.AttemptId,ModelPhase::Generate).await,Err(Error) if Error.Code=="Gateway.Budget")
    );
    assert_eq!(Native.Calls.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn PermitsBelongToTheHostAndSharedCapacityIsNotReacquired() {
    let (_Dir, Store, Context, Drivers, _) = Fixture().await;
    let Target = Target("a", "brain");
    PersistTarget(&Store, &Target, &Policy(), &Requirements()).await;
    let Prepared = PreparedModel::Admit(
        Drivers.clone(),
        &Target,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Other = ArmillaryServerPorts::ResourceScheduler::default();
    let Wrong = Other
        .Acquire("gpu", 1, &Context.Control.Cancel)
        .await
        .unwrap();
    let mut Selected = Context.clone();
    Selected.Snapshot.Instance = Target.Model.Instance.clone();
    Selected.Snapshot.Binding = Target.Model.Binding.clone();
    assert_eq!(
        Drivers
            .MeasureGranted(&Wrong, &Selected.Inference(), &[], &[], 3)
            .await
            .unwrap_err()
            .Code,
        "Gateway.Permit"
    );
    let Occupied = Drivers
        .Transport
        .Scheduler
        .Acquire("gpu", 1, &Context.Control.Cancel)
        .await
        .unwrap();
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "Queued",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    assert!(
        matches!(Prepared.Grant(Arc::new(Store.clone()),&Admitted.AttemptId,ModelPhase::Measure).await,Err(Error) if Error.Code=="Gateway.QueueTimeout")
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Admitted.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Cancelled
    );
    drop(Occupied);
    assert!(
        matches!(Prepared.Grant(Arc::new(Store.clone()), &Admitted.AttemptId, ModelPhase::Measure).await, Err(Error) if Error.Code == "Gateway.ReplayRequired")
    );
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "after-queue",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), Prepared.Measure(Grant))
        .await
        .unwrap()
        .unwrap();
}

#[derive(Default)]
struct HttpCalls {
    Chat: AtomicUsize,
    Embed: AtomicUsize,
    Credentials: Mutex<Vec<Option<String>>>,
}
async fn HttpChat(
    axum::extract::State(Calls): axum::extract::State<Arc<HttpCalls>>,
    Headers: axum::http::HeaderMap,
    axum::Json(Body): axum::Json<Value>,
) -> impl axum::response::IntoResponse {
    Calls.Chat.fetch_add(1, Ordering::SeqCst);
    Calls.Credentials.lock().unwrap().push(
        Headers
            .get("Authorization")
            .map(|Value| Value.to_str().unwrap().to_owned()),
    );
    assert_eq!(Body["model"], "local-brain");
    (
        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":3},"completion_tokens_details":{"reasoning_tokens":1},"native_extension":{"opaque":true}}})
        ),
    )
}
async fn HttpEmbed(
    axum::extract::State(Calls): axum::extract::State<Arc<HttpCalls>>,
    axum::Json(Body): axum::Json<Value>,
) -> axum::Json<Value> {
    Calls.Embed.fetch_add(1, Ordering::SeqCst);
    assert_eq!(Body["input"], json!(["original evidence"]));
    axum::Json(
        json!({"model":Body["model"],"data":[{"index":0,"embedding":[1.0,0.0]}],"usage":{"prompt_tokens":2}}),
    )
}
async fn Http() -> (String, Arc<HttpCalls>, tokio::task::JoinHandle<()>) {
    let Calls = Arc::new(HttpCalls::default());
    let Router = axum::Router::new()
        .route("/v1/chat/completions", axum::routing::post(HttpChat))
        .route("/v1/embeddings", axum::routing::post(HttpEmbed))
        .with_state(Calls.clone());
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Address = format!("http://{}/v1", Listener.local_addr().unwrap());
    let Server = tokio::spawn(async move {
        axum::serve(Listener, Router).await.unwrap();
    });
    (Address, Calls, Server)
}
#[tokio::test]
async fn VllmChatDriverRunsUnderGatewayGrantAndStreamIsRecordedBeforeEvents() {
    let (_Dir, Store, Context, Drivers, _) = Fixture().await;
    let (Url, Calls, Server) = Http().await;
    let mut Target = Target("Chat", "local-brain");
    Target.Model.Instance.Endpoint = Url;
    VllmTarget(&mut Target, &Drivers);
    let mut NativeRequirements = Requirements();
    NativeRequirements.Profiles.clear();
    PersistTarget(&Store, &Target, &Policy(), &NativeRequirements).await;
    for (Metric, Rate) in [("Input", "0.02"), ("Output", "0.04")] {
        Store.PublishGatewayConfiguration(&Publish("Prices", json!({"Id":Metric,"Revision":1,"Instance":{"Id":"Chat"},"Metric":Metric,"Unit":"Token","Currency":"USD","PricePerUnit":Rate,"EffectiveFromUnixMs":0,"Precision":6}))).await.unwrap();
    }
    let Messages = [TextMessage("User", "hello")];
    let Prepared = PreparedModel::Admit(
        Drivers,
        &Target,
        &Policy(),
        &NativeRequirements,
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &Messages,
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let Admitted = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "http-measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Admitted.AttemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    Prepared.Measure(Grant).await.unwrap();
    let Attempt = AdmitAttempt(
        &Store,
        &Context,
        &Prepared,
        "http-generate",
        GatewayPurpose::Generate,
        Some(20),
    )
    .await;
    let Grant = Prepared
        .Grant(
            Arc::new(Store.clone()),
            &Attempt.AttemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let Output = tokio::time::timeout(
        Duration::from_secs(2),
        Prepared.Generate(
            Grant,
            &Events {
                Store: Store.clone(),
                Attempt: Attempt.AttemptId.clone(),
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    Store
        .Journal("s", &Context.RunId)
        .CommitSampling(
            &SamplingReservation {
                Id: Attempt.AttemptId.clone(),
                Tokens: 20,
            },
            &Output,
        )
        .await
        .unwrap();
    let Recorded = Store.GatewayAttempt(&Attempt.AttemptId).await.unwrap();
    let Usage = Recorded.Usage.unwrap();
    assert_eq!(Usage.Quantities[0].Quantity.as_deref(), Some("5"));
    assert_eq!(
        Usage.Quantities[0].Provenance,
        GatewayUsageProvenance::Reported
    );
    assert_eq!(Usage.Quantities[2].IncludedIn.as_deref(), Some("Input"));
    assert_eq!(Usage.Quantities[3].IncludedIn.as_deref(), Some("Output"));
    assert_eq!(
        Usage.Raw.unwrap()["Native"]["native_extension"]["opaque"],
        true
    );
    let Costs = Recorded.Costs.unwrap();
    assert_eq!(Costs[0].Provenance, "Estimated");
    assert_eq!(Costs[0].Amount.as_deref(), Some("0.18"));
    assert_eq!(Costs[0].Lines.as_ref().unwrap().len(), 2);
    assert_eq!(Recorded.PriceSnapshot.unwrap().len(), 2);
    assert_eq!(Calls.Chat.load(Ordering::SeqCst), 1);
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
    Server.abort();
}
#[tokio::test]
async fn RealEmbeddingAdapterPreservesServiceOwnershipFingerprintAndSharedPermit() {
    use ArmillaryDrivers::Capabilities::OpenAiEmbeddings;
    use ArmillaryServerPorts::CapabilityDriver;
    let (_Dir, Store, _Context, Models, _) = Fixture().await;
    let (Url, Calls, Server) = Http().await;
    let Driver = Arc::new(OpenAiEmbeddings {
        Transport: Models.Transport.clone(),
    });
    let Caps = ArmillaryServerCore::Capabilities::New(
        vec![Driver.clone()],
        Arc::new(Store.clone()),
        Models.Transport.Scheduler.clone(),
        Store.clone(),
    )
    .unwrap();
    let Instance:BackendInstance=serde_json::from_value(json!({"Id":"Embed","Revision":1,"Driver":"OpenAI-Embeddings","Endpoint":Url,"ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{}})).unwrap();
    let Capability:CapabilityDefinition=serde_json::from_value(json!({"Id":"Text.Embedding","Revision":1,"Version":"1.0.0","InputSchema":{"type":"object","properties":{"Texts":{"type":"array","items":{"type":"string"}}},"required":["Texts"],"additionalProperties":false},"OutputSchema":{"type":"object","required":["Vectors","Dimensions"]},"ParametersSchema":{"type":"object","additionalProperties":false},"Streaming":false,"SideEffect":"None"})).unwrap();
    let Binding:CapabilityBinding=serde_json::from_value(json!({"Id":"embedding","Revision":1,"Instance":{"Id":"Embed","Revision":1},"Capability":{"Id":"Text.Embedding","Revision":1},"Model":"local-embed","Parameters":{},"TimeoutSeconds":10,"MaxOutputBytes":4096})).unwrap();
    let Resolved = ResolvedCapability {
        Instance: Instance.clone(),
        Binding: Binding.clone(),
        Capability: Capability.clone(),
        DriverDigest: Driver.ImplementationDigest(),
    };
    let Target=GatewayFrozenCapabilityTarget{Kind:"Capability".into(),Id:"embedding".into(),Capability:Resolved.clone(),InstancePolicy:serde_json::from_value(json!({"Id":"Embed","Revision":1,"Instance":{"Id":"Embed","Revision":1},"Enabled":true})).unwrap()};
    Store
        .PublishConfig("Instances", 0, json!(Instance))
        .await
        .unwrap();
    Store
        .PublishConfig("Capabilities", 0, json!(Capability))
        .await
        .unwrap();
    Store
        .PublishConfig("CapabilityBindings", 0, json!(Binding))
        .await
        .unwrap();
    Store
        .PublishGatewayConfiguration(&Publish("InstancePolicies", json!(Target.InstancePolicy)))
        .await
        .unwrap();
    let Spec =
        ArmillaryServerPorts::MemoryIndexContracts::EmbeddingSpec::FromResolved(&Resolved, 2)
            .unwrap();
    let NativeRequirements:GatewayNativeRequirements=serde_json::from_value(json!({"Capabilities":["Text.Embedding"],"Profiles":[],"ContinuationFormats":[],"EmbeddingFingerprint":Spec.Fingerprint})).unwrap();
    let Input = json!({"Texts":["original evidence"]});
    let Cancel = tokio_util::sync::CancellationToken::new();
    let Prepared = PreparedCapability::Admit(
        Caps.clone(),
        &Target,
        &Policy(),
        &NativeRequirements,
        CapabilityInput {
            Context: None,
            Cancel: &Cancel,
            Value: &Input,
        },
    )
    .unwrap();
    let mut Wrong = Target.clone();
    Wrong.Capability.Binding.Model = Some("different-model".into());
    assert!(
        matches!(PreparedCapability::Admit(Caps.clone(),&Wrong,&Policy(),&NativeRequirements,CapabilityInput{Context:None,Cancel:&Cancel,Value:&Input}),Err(Error) if Rejection(&Error)==GatewayRejection::EmbeddingFingerprint)
    );
    Wrong.Id = "wrong".into();
    Wrong.Capability.Binding.Id = "other-embedding".into();
    let Targets = vec![
        GatewayFrozenTarget::Capability(Target.clone()),
        GatewayFrozenTarget::Capability(Wrong),
    ];
    let Route: GatewayRoute = serde_json::from_value(json!({"Id":"embedding-route","Revision":1,"Enabled":true,"Aliases":[],"Strategy":"Priority","Policy":{"Id":"local","Revision":1},"Requirements":NativeRequirements,"Candidates":Targets.iter().map(|Target|json!({"Id":TargetId(Target),"Target":TargetIdentity(Target).Target,"Priority":0,"Weight":1})).collect::<Vec<_>>()})).unwrap();
    let Pool = AdmitCapabilityRoute(
        Caps,
        &GatewayRouteSnapshot {
            Route,
            Policy: Policy(),
            Targets,
        },
        CapabilityInput {
            Context: None,
            Cancel: &Cancel,
            Value: &Input,
        },
    )
    .unwrap();
    assert_eq!(Pool.Prepared.len(), 1);
    assert_eq!(
        Pool.Admissions[1].Rejection,
        Some(GatewayRejection::EmbeddingFingerprint)
    );
    assert_eq!(
        Pool.EffectiveRequestDigests()["embedding"],
        Prepared.EffectiveRequestDigest()
    );
    let Call=CallSpec{SelectionId: None,Intent:serde_json::from_value(json!({"CallId":"embedding-job","Owner":{"Kind":"Host","OperationId":"index-operation"},"Consumer":"Memory.Index","Purpose":"Embed","RequestDigest":Prepared.RequestDigest(),"CreatedAtUnixMs":1000})).unwrap(),Route:None,FixedTarget:Some(Prepared.Target().clone())};
    Store.AcceptGatewayCall(&Call).await.unwrap();
    let Decision:GatewayRouteDecision=serde_json::from_value(json!({"CallId":"embedding-job","AttemptId":"embedding-attempt","Consumer":"Memory.Index","Target":Prepared.Target(),"InstancePolicy":{"Id":"Embed","Revision":1},"SelectionOrdinal":0,"Candidates":[{"CandidateId":"embedding","State":"Selected"}],"DecidedAtUnixMs":1000})).unwrap();
    let Attempt = Store
        .PrepareGatewayAttempt(&Admission {
            Decision,
            EffectiveRequestDigest: Some(Prepared.EffectiveRequestDigest().into()),
            Estimates: vec![],
            Bound: None,
            Execution: None,
        })
        .await
        .unwrap();
    let Grant = Prepared
        .Grant(Arc::new(Store.clone()), &Attempt.AttemptId)
        .await
        .unwrap();
    let Output = tokio::time::timeout(Duration::from_secs(2), Prepared.Invoke(Grant))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Spec.Vectors(&Output.Data, 1).unwrap(), vec![vec![1.0, 0.0]]);
    let Usage = Store
        .GatewayAttempt(&Attempt.AttemptId)
        .await
        .unwrap()
        .Usage
        .unwrap();
    assert_eq!(Usage.Quantities[0].Quantity.as_deref(), Some("2"));
    assert_eq!(
        Usage.Quantities[0].Provenance,
        GatewayUsageProvenance::Reported
    );
    assert_eq!(Calls.Embed.load(Ordering::SeqCst), 1);
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Settled
    );
    assert_eq!(
        Store
            .GatewayResponse(&Attempt.AttemptId)
            .await
            .unwrap()
            .unwrap()
            .Payload["Usage"]["prompt_tokens"],
        2
    );
    Server.abort();
}
#[tokio::test]
async fn NativeContinuationStaysWithItsOriginAndUnofferedControlsAreNotApplied() {
    let (_Dir, Store, Context, Drivers, _) = Fixture().await;
    let FirstTarget = Target("a", "brain");
    let SecondTarget = Target("b", "brain");
    let mut Selected = Context.clone();
    Selected.Snapshot.Instance = FirstTarget.Model.Instance.clone();
    Selected.Snapshot.Binding = FirstTarget.Model.Binding.clone();
    let Responses = ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Store));
    let Payload: NativeResponsePayload = serde_json::from_value(
        json!({"Version":"1","Response":"{\"Signature\":\"opaque\"}","Events":[],"Continuation":{"State":"server-side"}}),
    )
    .unwrap();
    let Message = Responses
        .Capture(
            &Selected.Inference(),
            TextMessage("Assistant", "saved"),
            "Fixture.Native",
            &Payload,
        )
        .await
        .unwrap();
    assert!(
        PreparedModel::Admit(
            Drivers.clone(),
            &FirstTarget,
            &Policy(),
            &Requirements(),
            ModelInput {
                Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
                Messages: std::slice::from_ref(&Message),
                Tools: &[],
                Remaining: 20
            }
        )
        .is_ok()
    );
    assert!(
        matches!(PreparedModel::Admit(Drivers.clone(),&SecondTarget,&Policy(),&Requirements(),ModelInput { Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),Messages:&[Message],Tools:&[],Remaining:20}),Err(Error) if Rejection(&Error)==GatewayRejection::Continuation)
    );
    // A control the candidate does not offer is recorded as unapplied and
    // leaves the request as it would be without it.
    let Plain = PreparedModel::Admit(
        Drivers.clone(),
        &FirstTarget,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    let mut Forbidden = Context;
    Forbidden.ModelControls = Some(serde_json::from_value(json!({"escape":"Model"})).unwrap());
    let Unapplied = PreparedModel::Admit(
        Drivers,
        &FirstTarget,
        &Policy(),
        &Requirements(),
        ModelInput {
            Owner: ArmillaryServerPorts::InferenceOwner::Session(&Forbidden),
            Messages: &[],
            Tools: &[],
            Remaining: 20,
        },
    )
    .unwrap();
    assert_eq!(
        Unapplied.EffectiveRequestDigest(),
        Plain.EffectiveRequestDigest()
    );
}

#[path = "Gateway/Queue.rs"]
mod Queue;

#[path = "Gateway/Resilience.rs"]
mod Resilience;

#[path = "Gateway/Accounts.rs"]
mod Accounts;

#[path = "Gateway/Burst.rs"]
mod Burst;
