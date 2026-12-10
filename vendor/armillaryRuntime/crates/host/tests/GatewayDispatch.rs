use ArmillaryCore::{
    Control, EventSink, Journal, ModelOutput, Result, SamplingKind, SamplingReservation,
    SessionContext, ToolSpec, digest,
    Gateway::{
        GatewayConfigurationStore,
        Dispatch::{ModelDispatch, ModelRequestCheck},
        Ledger::*,
    },
    textMessage,
};
use ArmillaryDrivers::{HttpTransport, ModelDriver, ModelDrivers, Recipes};
use ArmillaryGateway::{RouteAdmission::*, Dispatch::ModelPhase, *};
use ArmillaryProtocol::*;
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
    calls: AtomicUsize,
    bodies: Mutex<Vec<Value>>,
}
impl Native {
    fn render(
        &self,
        context: &ArmillaryCore::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<Recipes::EffectiveRequest> {
        Recipes::resolve(
            &self.manifest(),
            context.instance,
            context.binding,
            context.controls,
            |plan| plan.finish(&Default::default(), json!({}), vec![]),
        )?
        .finish(
            json!({"model":context.binding.providerModel,"messages":messages,"tools":tools}),
            &[],
            Recipes::OutputBudget {
                pointer: "/max_tokens",
                maximum: context.binding.maxOutputTokens,
                remaining,
            },
        )
    }
}
#[async_trait]
impl ModelDriver for Native {
    fn nativeFormats(&self) -> &'static [&'static str] {
        &["fixture.native"]
    }
    fn manifest(&self) -> DriverManifest {
        serde_json::from_value(json!({"id":"native","version":"1.0.0","protocol":"fixtureNative","capabilities":["chat"],"remoteCancellation":false,"modelRecipes":{"version":"1","profiles":["agent"]}})).unwrap()
    }
    fn implementationDigest(&self) -> String {
        digest(b"native")
    }
    fn validateInstance(&self, _: &BackendInstance) -> Result<()> {
        Ok(())
    }
    fn validateBinding(&self, _: &BackendInstance, _: &ModelBinding) -> Result<()> {
        Ok(())
    }
    fn preflight(
        &self,
        context: &ArmillaryCore::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ModelRequestCheck> {
        let request = self.render(context, messages, tools, remaining)?;
        Ok(ModelRequestCheck {
            sequenceOutputTokens: None,
            digest: ArmillaryCore::StableJson::digest(
                &json!({"body":request.body,"headers":request.headers,"query":request.query,"betas":request.betas}),
            ),
            outputTokens: request.body["max_tokens"].as_u64().unwrap(),
        })
    }
    async fn probe(&self, _: &BackendInstance) -> Result<Value> {
        Ok(json!({}))
    }
    async fn measure(
        &self,
        context: &ArmillaryCore::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ContextMeasurement> {
        self.bodies
            .lock()
            .unwrap()
            .push(self.render(context, messages, tools, remaining)?.body);
        let mut measured = ArmillaryCore::Context::measurement(
            context.binding,
            "utf8Estimate",
            10,
            None,
            remaining,
        )?;
        if context.binding.providerModel == "wrong-measurement" {
            measured.binding.id = "another".into();
        }
        Ok(measured)
    }
    async fn infer(
        &self,
        context: &ArmillaryCore::InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        eventSink: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.bodies
            .lock()
            .unwrap()
            .push(self.render(context, messages, tools, remaining)?.body);
        eventSink
            .emit("model.text", json!({"text":"answer"}))
            .await?;
        if context.binding.providerModel == "hang" {
            std::future::pending::<()>().await;
        }
        Ok(ModelOutput {
            message: textMessage("assistant", "answer"),
            outputTokens: 2,
        })
    }
}
fn policy() -> GatewayPolicy {
    serde_json::from_value(json!({"id":"local","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":100,"maxQueued":8})).unwrap()
}
fn requirements() -> GatewayNativeRequirements {
    serde_json::from_value(json!({"capabilities":["chat"],"profiles":["agent"],"continuationFormats":[],"minimumContextTokens":100})).unwrap()
}
fn target(id: &str, model: &str) -> GatewayFrozenModelTarget {
    serde_json::from_value(json!({"id":id,"kind":"model","model":{"instance":{"id":id,"revision":1,"driver":"native","endpoint":"http://127.0.0.1:1","resourceGroup":"gpu","maxConcurrency":1,"parameters":{}},"binding":{"id":id,"revision":1,"instance":{"id":id,"revision":1},"providerModel":model,"contextTokens":4096,"maxOutputTokens":64,"capabilities":["chat"],"parameters":{"max_tokens":3,"future_vendor_field":{"levels":[1,2,3]}},"recipe":{"version":"1","profile":"agent","runOverridePaths":["/temperature"]}}},"instancePolicy":{"id":id,"revision":1,"instance":{"id":id,"revision":1},"enabled":true},"driverDigest":digest(b"native")})).unwrap()
}
/// Point a target at the vLLM Chat Completions API.
fn vllmTarget(target: &mut GatewayFrozenModelTarget, drivers: &ModelDrivers) {
    nativeTarget(target, drivers, "vLLM");
}
/// Point a target at a built-in Chat Completions API in its native configuration:
/// an explicit context meter on the instance and an `agent` Recipe on the binding.
fn nativeTarget(target: &mut GatewayFrozenModelTarget, drivers: &ModelDrivers, driver: &str) {
    target.model.instance.driver = driver.into();
    target.model.instance.parameters = json!({"contextMeter":"utf8Estimate"});
    target.model.binding.capabilities = vec!["chat".into(), "tools".into(), "reasoning".into()];
    target.model.binding.parameters = json!({});
    target.model.binding.recipe =
        Some(serde_json::from_value(json!({"version":"1","profile":"agent"})).unwrap());
    target.driverDigest = drivers.implementationDigest(driver).unwrap().into();
}
fn publish(kind: &str, value: Value) -> GatewayPublishRequest {
    serde_json::from_value(json!({"operationId":format!("{}-{}",kind,value["id"].as_str().unwrap()),"expectedRevision":0,"configuration":{"kind":kind,"value":value}})).unwrap()
}
async fn fixture() -> (
    tempfile::TempDir,
    Store,
    SessionContext,
    Arc<ModelDrivers>,
    Arc<Native>,
) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    store
        .createSession(
            "s",
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "run",
            &serde_json::from_value(json!({"input":"hello"})).unwrap(),
        )
        .await
        .unwrap();
    store
        .journal("s", &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        sessionId: "s".into(),
        workspaceId: "w".into(),
        runId: run.id,
        modelControls: None,
        snapshot,
        control: Arc::new(Control::default()),
    };
    let native = Arc::new(Native::default());
    let drivers = Arc::new(nativeDrivers(&store, BTreeMap::new(), Some(native.clone())));
    (dir, store, context, drivers, native)
}
/// Built-in provider APIs over `secrets`, with their continuations kept in `store`.
fn nativeDrivers(
    store: &Store,
    secrets: BTreeMap<String, std::path::PathBuf>,
    fixtureDriver: Option<Arc<Native>>,
) -> ModelDrivers {
    let transport = Arc::new(HttpTransport::new(secrets).unwrap());
    let responses = Arc::new(ArmillaryCore::Native::NativeResponses::new(Arc::new(
        store.clone(),
    )));
    let mut drivers = ArmillaryDrivers::Native::builtIn(&transport, &responses);
    drivers.extend(fixtureDriver.map(|driver| driver as Arc<dyn ModelDriver>));
    ModelDrivers::new(transport, drivers).unwrap()
}
async fn persistTarget(
    store: &Store,
    target: &GatewayFrozenModelTarget,
    policy: &GatewayPolicy,
    requirements: &GatewayNativeRequirements,
) {
    store
        .publishConfig("instances", 0, json!(target.model.instance))
        .await
        .unwrap();
    store
        .publishConfig("bindings", 0, json!(target.model.binding))
        .await
        .unwrap();
    store
        .publishGatewayConfiguration(&publish("instancePolicies", json!(target.instancePolicy)))
        .await
        .unwrap();
    publishModelRoute(
        store,
        &target.model.binding.id,
        target,
        policy,
        requirements,
    )
    .await;
}
async fn publishModelRoute(
    store: &Store,
    routeId: &str,
    target: &GatewayFrozenModelTarget,
    policy: &GatewayPolicy,
    requirements: &GatewayNativeRequirements,
) {
    store
        .publishGatewayConfiguration(&publish("policies", json!(policy)))
        .await
        .unwrap();
    let id = &target.id;
    store.publishGatewayConfiguration(&publish("routes", json!({
        "id":routeId, "revision":1, "enabled":true, "aliases":[], "strategy":"priority",
        "policy":{"id":policy.id,"revision":policy.revision}, "requirements":requirements,
        "candidates":[{"id":id, "target":{"kind":"model","reference":{"id":target.model.binding.id, "revision":target.model.binding.revision}}, "priority":0, "weight":1}]
    }))).await.unwrap();
}

async fn fixtureRoute(
    store: &Store,
    prepared: &PreparedModel,
    routeId: &str,
) -> GatewayRouteSnapshot {
    let identity = prepared.target();
    let (kind, reference) = ArmillaryCore::Gateway::targetReference(&identity.target);
    let route = store.gatewayRouteNamed(routeId).await.unwrap();
    let GatewayConfiguration::Policies(config) = store
        .gatewayConfiguration("policies", &route.policy)
        .await
        .unwrap()
    else {
        panic!("expected the fixture route policy")
    };
    let candidate = route.candidates[0].id.clone();
    let target = GatewayFrozenModelTarget {
        id: candidate.clone(),
        kind: "model".into(),
        model: ResolvedModel {
            binding: serde_json::from_value(
                store
                    .config(kind, &reference.id, reference.revision)
                    .await
                    .unwrap(),
            )
            .unwrap(),
            instance: serde_json::from_value(
                store
                    .config(
                        "instances",
                        &identity.instance.id,
                        identity.instance.revision,
                    )
                    .await
                    .unwrap(),
            )
            .unwrap(),
        },
        instancePolicy: store
            .gatewayInstancePolicy(&identity.instance)
            .await
            .unwrap()
            .unwrap(),
        driverDigest: identity.driverDigest.clone(),
    };
    GatewayRouteSnapshot {
        route,
        policy: config.value,
        targets: vec![GatewayFrozenTarget::Model(target)],
    }
}
async fn fixtureAdmission(
    store: &Store,
    prepared: &PreparedModel,
    snapshot: GatewayRouteSnapshot,
    intent: GatewayCallIntent,
    estimates: Vec<QuotaEstimate>,
    tokens: Option<u64>,
) -> GatewayAttempt {
    let candidate = snapshot.route.candidates[0].id.clone();
    let attemptId = format!("attempt:{}", intent.callId);
    let nowUnixMs = intent.createdAtUnixMs;
    prepareRoutedCall(
        store,
        &CallSpec {
            intent,
            selectionId: None,
            route: Some(snapshot),
            fixedTarget: None,
        },
        RoutedAdmission {
            bound: None,
            attemptId: &attemptId,
            candidates: &[CandidateAdmission {
                id: candidate.clone(),
                rejection: None,
            }],
            estimates,
            execution: tokens.map(|tokens| ExecutionReservation::ReserveRun {
                kind: SamplingKind::Main,
                tokens,
            }),
            nowUnixMs,
            effectiveRequestDigests: BTreeMap::from([(
                candidate,
                prepared.effectiveRequestDigest().into(),
            )]),
        },
    )
    .await
    .unwrap()
}
fn runIntent(
    context: &SessionContext,
    prepared: &PreparedModel,
    id: &str,
    purpose: GatewayPurpose,
) -> GatewayCallIntent {
    GatewayCallIntent {
        executionFence: None,
        callId: id.into(),
        owner: GatewayCallOwner::Run(GatewayRunOwner {
            kind: "run".into(),
            sessionId: context.sessionId.clone(),
            runId: context.runId.clone(),
            agentExecutionId: None,
        }),
        consumer: "main".into(),
        purpose,
        requestDigest: prepared.requestDigest().into(),
        createdAtUnixMs: 1000,
    }
}
async fn admitAttempt(
    store: &Store,
    context: &SessionContext,
    prepared: &PreparedModel,
    id: &str,
    purpose: GatewayPurpose,
    tokens: Option<u64>,
) -> GatewayAttempt {
    let (_, binding) = ArmillaryCore::Gateway::targetReference(&prepared.target().target);
    fixtureAdmission(
        store,
        prepared,
        fixtureRoute(store, prepared, &binding.id).await,
        runIntent(context, prepared, id, purpose),
        vec![],
        tokens,
    )
    .await
}
struct Events {
    store: Store,
    attempt: String,
}
#[async_trait]
impl EventSink for Events {
    async fn emit(&self, kind: &str, _: Value) -> Result<()> {
        if kind.starts_with("model.") {
            assert_eq!(
                self.store.gatewayAttempt(&self.attempt).await?.state,
                GatewayAttemptState::Streaming
            );
        }
        Ok(())
    }
}
#[tokio::test]
async fn nativeRenderIsSharedByMeasurementAndGenerationAndJournalCommitsOnce() {
    let (_dir, store, context, drivers, native) = fixture().await;
    let target = target("a", "brain");
    persistTarget(&store, &target, &policy(), &requirements()).await;
    let messages = [textMessage("user", "hello")];
    let prepared = PreparedModel::admit(
        drivers.clone(),
        &target,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &messages,
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    assert_eq!(prepared.outputTokens(), 3);
    let attempt = admitAttempt(
        &store,
        &context,
        &prepared,
        "generate",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    assert!(
        matches!(prepared.grant(Arc::new(store.clone()),&attempt.attemptId,ModelPhase::Generate).await,Err(error) if error.code=="gateway.measurementRequired")
    );
    let admitted = admitAttempt(
        &store,
        &context,
        &prepared,
        "measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &admitted.attemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    let measured = prepared.measure(grant).await.unwrap();
    assert_eq!(measured.reservedOutputTokens, 3);
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &attempt.attemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let output = tokio::time::timeout(
        Duration::from_secs(2),
        prepared.generate(
            grant,
            &Events {
                store: store.clone(),
                attempt: attempt.attemptId.clone(),
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        store
            .gatewayResponse(&attempt.attemptId)
            .await
            .unwrap()
            .is_some()
    );
    let sample = SamplingReservation {
        id: attempt.attemptId.clone(),
        tokens: 3,
    };
    let journal = store.journal("s", &context.runId);
    journal.commitSampling(&sample, &output).await.unwrap();
    journal.commitSampling(&sample, &output).await.unwrap();
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 2);
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    assert!(
        matches!(prepared.grant(Arc::new(store.clone()),&attempt.attemptId,ModelPhase::Generate).await,Err(error) if error.code=="gateway.replayRequired")
    );
    let bodies = native.bodies.lock().unwrap();
    assert_eq!(bodies[0], bodies[1]);
    assert_eq!(bodies[1]["future_vendor_field"]["levels"], json!([1, 2, 3]));
}
#[tokio::test]
async fn everyCandidateChecksNativeParametersProfilesAndContext() {
    let (_dir, _store, context, drivers, _native) = fixture().await;
    let mut targets = vec![];
    for (id, change) in [("good", 0), ("profile", 2), ("small", 3), ("identity", 4)] {
        let mut target = target(id, "brain");
        match change {
            2 => target.model.binding.recipe.as_mut().unwrap().profile = "other".into(),
            3 => target.model.binding.contextTokens = 99,
            4 => {
                target
                    .model
                    .binding
                    .parameters
                    .as_object_mut()
                    .unwrap()
                    .insert("model".into(), json!("injected"));
            }
            _ => {}
        }
        targets.push(GatewayFrozenTarget::Model(target));
    }
    let route:GatewayRoute=serde_json::from_value(json!({"id":"main","revision":1,"enabled":true,"aliases":[],"strategy":"roundRobin","policy":{"id":"local","revision":1},"requirements":requirements(),"candidates":targets.iter().map(|target|json!({"id":targetId(target),"target":targetIdentity(target).target,"priority":0,"weight":1})).collect::<Vec<_>>()})).unwrap();
    let snapshot = GatewayRouteSnapshot {
        route,
        policy: policy(),
        targets,
    };
    let pool = admitModelRoute(
        drivers,
        &snapshot,
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    assert_eq!(pool.prepared.len(), 1);
    assert_eq!(
        pool.admissions
            .iter()
            .map(|admission| admission.rejection.clone())
            .collect::<Vec<_>>(),
        vec![
            None,
            Some(GatewayRejection::NativeProfile),
            Some(GatewayRejection::Context),
            Some(GatewayRejection::Parameters)
        ]
    );
    let selected = selectTarget(
        &snapshot,
        &pool.admissions,
        DecisionContext {
            callId: "call",
            attemptId: "attempt",
            consumer: "main",
            ordinal: 9,
            nowUnixMs: 1000,
        },
    )
    .unwrap();
    assert_eq!(selected.target.instance.id, "good");
}
#[tokio::test]
async fn logicalInputStaysSameAcrossTargetsButEffectiveIdentityDoesNot() {
    let (_dir, _store, context, drivers, _) = fixture().await;
    let firstTarget = target("a", "brain-one");
    let secondTarget = target("b", "brain-two");
    let attempt = PreparedModel::admit(
        drivers.clone(),
        &firstTarget,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let secondPrepared = PreparedModel::admit(
        drivers,
        &secondTarget,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    assert_eq!(attempt.requestDigest(), secondPrepared.requestDigest());
    assert_ne!(
        attempt.effectiveRequestDigest(),
        secondPrepared.effectiveRequestDigest()
    );
}

#[tokio::test]
async fn durableRotationBindsTheSelectedNativeRequestAndItsMeasurement() {
    let (_dir, store, context, drivers, native) = fixture().await;
    let targets = vec![target("a", "brain-one"), target("b", "brain-two")];
    for target in &targets {
        persistTarget(&store, target, &policy(), &requirements()).await;
    }
    let targets: Vec<_> = targets
        .into_iter()
        .map(GatewayFrozenTarget::Model)
        .collect();
    let route: GatewayRoute = serde_json::from_value(json!({"id":"main","revision":1,"enabled":true,"aliases":[],"strategy":"roundRobin","policy":{"id":"local","revision":1},"requirements":requirements(),"candidates":targets.iter().map(|target|json!({"id":targetId(target),"target":targetIdentity(target).target,"priority":0,"weight":1})).collect::<Vec<_>>()})).unwrap();
    store
        .publishGatewayConfiguration(&publish("routes", json!(route)))
        .await
        .unwrap();
    let snapshot = GatewayRouteSnapshot {
        route,
        policy: policy(),
        targets,
    };
    let pool = admitModelRoute(
        drivers.clone(),
        &snapshot,
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    for (index, selected) in ["a", "b"].into_iter().enumerate() {
        let prepared = &pool.prepared[selected];
        let callId = format!("routed-{index}");
        let call = CallSpec {
            selectionId: None,
            intent: GatewayCallIntent {
                executionFence: None,
                callId: callId.clone(),
                owner: GatewayCallOwner::Run(GatewayRunOwner {
                    kind: "run".into(),
                    sessionId: context.sessionId.clone(),
                    runId: context.runId.clone(),
                    agentExecutionId: None,
                }),
                consumer: "main".into(),
                purpose: GatewayPurpose::Generate,
                requestDigest: prepared.requestDigest().into(),
                createdAtUnixMs: 1000,
            },
            route: Some(snapshot.clone()),
            fixedTarget: None,
        };
        let attemptId = format!("attempt:{callId}");
        let attempt = prepareRoutedCall(
            &store,
            &call,
            RoutedAdmission {
                bound: None,
                attemptId: &attemptId,
                candidates: &pool.admissions,
                estimates: vec![],
                execution: Some(ExecutionReservation::ReserveRun {
                    kind: SamplingKind::Main,
                    tokens: 3,
                }),
                nowUnixMs: 1000,
                effectiveRequestDigests: pool.effectiveRequestDigests(),
            },
        )
        .await
        .unwrap();
        assert_eq!(attempt.decision.target.instance.id, selected);
        assert_eq!(
            attempt.effectiveRequestDigest.as_deref(),
            Some(prepared.effectiveRequestDigest())
        );
        // Selection is frozen first; measurement is attributed to that exact request.
        let measured = admitAttempt(
            &store,
            &context,
            prepared,
            &format!("measure-routed-{index}"),
            GatewayPurpose::Measure,
            None,
        )
        .await;
        let grant = prepared
            .grant(
                Arc::new(store.clone()),
                &measured.attemptId,
                ModelPhase::Measure,
            )
            .await
            .unwrap();
        prepared.measure(grant).await.unwrap();
        if index == 0 {
            let mut altered = policy();
            altered.id = "alternate".into();
            altered.maxQueueMs += 1;
            let GatewayFrozenTarget::Model(target) = &snapshot.targets[0] else {
                panic!()
            };
            let changed = PreparedModel::admit(
                drivers.clone(),
                target,
                &altered,
                &requirements(),
                ModelInput {
                    owner: ArmillaryCore::InferenceOwner::Session(&context),
                    messages: &[],
                    tools: &[],
                    remaining: 20,
                },
            )
            .unwrap();
            publishModelRoute(&store, "alternate", target, &altered, &requirements()).await;
            let admitted = fixtureAdmission(
                &store,
                &changed,
                fixtureRoute(&store, &changed, "alternate").await,
                runIntent(
                    &context,
                    &changed,
                    "changed-measure",
                    GatewayPurpose::Measure,
                ),
                vec![],
                None,
            )
            .await;
            let grant = changed
                .grant(
                    Arc::new(store.clone()),
                    &admitted.attemptId,
                    ModelPhase::Measure,
                )
                .await
                .unwrap();
            changed.measure(grant).await.unwrap();
            assert!(
                changed
                    .grant(Arc::new(store.clone()), &attemptId, ModelPhase::Generate)
                    .await
                    .is_err()
            );
            assert_eq!(
                store.gatewayAttempt(&attemptId).await.unwrap().state,
                GatewayAttemptState::Prepared
            );
        }
        let grant = prepared
            .grant(Arc::new(store.clone()), &attemptId, ModelPhase::Generate)
            .await
            .unwrap();
        let output = prepared
            .generate(
                grant,
                &Events {
                    store: store.clone(),
                    attempt: attemptId.clone(),
                },
            )
            .await
            .unwrap();
        store
            .journal("s", &context.runId)
            .commitSampling(
                &SamplingReservation {
                    id: attemptId,
                    tokens: 3,
                },
                &output,
            )
            .await
            .unwrap();
    }
    assert_eq!(native.calls.load(Ordering::SeqCst), 2);
    let bodies = native.bodies.lock().unwrap();
    assert_eq!(bodies[0], bodies[2]);
    assert_eq!(bodies[3], bodies[4]);
    assert_ne!(bodies[2]["model"], bodies[4]["model"]);
}

#[tokio::test]
async fn cancellationAfterSendIsUncertainAndRestartNeverResendsIt() {
    let (dir, store, context, drivers, native) = fixture().await;
    let target = target("a", "hang");
    persistTarget(&store, &target, &policy(), &requirements()).await;
    let prepared = PreparedModel::admit(
        drivers.clone(),
        &target,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let admitted = admitAttempt(
        &store,
        &context,
        &prepared,
        "cancel-measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &admitted.attemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    prepared.measure(grant).await.unwrap();
    let attempt = admitAttempt(
        &store,
        &context,
        &prepared,
        "cancel-generate",
        GatewayPurpose::Generate,
        Some(3),
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &attempt.attemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let events = Events {
        store: store.clone(),
        attempt: attempt.attemptId.clone(),
    };
    let cancel = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            while native.calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        context.control.cancel.cancel();
    };
    let (result, ()) = tokio::join!(prepared.generate(grant, &events), cancel);
    assert_eq!(result.unwrap_err().code, "run.cancelled");
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Uncertain
    );
    drop(events);
    drop(store);
    let reopened = Store::open(dir.path()).await.unwrap();
    reopened.recoverGatewayAttempts(2000).await.unwrap();
    assert!(
        matches!(prepared.grant(Arc::new(reopened), &attempt.attemptId, ModelPhase::Generate).await, Err(error) if error.code == "gateway.replayRequired")
    );
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    let free = tokio_util::sync::CancellationToken::new();
    tokio::time::timeout(
        Duration::from_secs(1),
        drivers.transport.scheduler.acquire("gpu", 1, &free),
    )
    .await
    .unwrap()
    .unwrap();
}
#[tokio::test]
async fn wrongMeasurementTargetAndInsufficientExecutionReservationCannotGenerate() {
    let (_dir, store, context, drivers, native) = fixture().await;
    let wrongMeasurementTarget = target("bad", "wrong-measurement");
    persistTarget(&store, &wrongMeasurementTarget, &policy(), &requirements()).await;
    let prepared = PreparedModel::admit(
        drivers.clone(),
        &wrongMeasurementTarget,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let admitted = admitAttempt(
        &store,
        &context,
        &prepared,
        "measure-wrong",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &admitted.attemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    assert_eq!(
        prepared.measure(grant).await.unwrap_err().code,
        "gateway.measurementMismatch"
    );
    let target = target("good", "brain");
    persistTarget(&store, &target, &policy(), &requirements()).await;
    let prepared = PreparedModel::admit(
        drivers,
        &target,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let admitted = admitAttempt(
        &store,
        &context,
        &prepared,
        "measure-good",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &admitted.attemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    prepared.measure(grant).await.unwrap();
    let attempt = admitAttempt(
        &store,
        &context,
        &prepared,
        "insufficient",
        GatewayPurpose::Generate,
        Some(1),
    )
    .await;
    assert!(
        matches!(prepared.grant(Arc::new(store.clone()),&attempt.attemptId,ModelPhase::Generate).await,Err(error) if error.code=="gateway.budget")
    );
    assert_eq!(native.calls.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn permitsBelongToTheHostAndSharedCapacityIsNotReacquired() {
    let (_dir, store, context, drivers, _) = fixture().await;
    let target = target("a", "brain");
    persistTarget(&store, &target, &policy(), &requirements()).await;
    let prepared = PreparedModel::admit(
        drivers.clone(),
        &target,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let other = ArmillaryCore::ResourceScheduler::default();
    let wrong = other
        .acquire("gpu", 1, &context.control.cancel)
        .await
        .unwrap();
    let mut selected = context.clone();
    selected.snapshot.instance = target.model.instance.clone();
    selected.snapshot.binding = target.model.binding.clone();
    assert_eq!(
        drivers
            .measureGranted(&wrong, &selected.inference(), &[], &[], 3)
            .await
            .unwrap_err()
            .code,
        "gateway.permit"
    );
    let occupied = drivers
        .transport
        .scheduler
        .acquire("gpu", 1, &context.control.cancel)
        .await
        .unwrap();
    let admitted = admitAttempt(
        &store,
        &context,
        &prepared,
        "queued",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    assert!(
        matches!(prepared.grant(Arc::new(store.clone()),&admitted.attemptId,ModelPhase::Measure).await,Err(error) if error.code=="gateway.queueTimeout")
    );
    assert_eq!(
        store
            .gatewayAttempt(&admitted.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Cancelled
    );
    drop(occupied);
    assert!(
        matches!(prepared.grant(Arc::new(store.clone()), &admitted.attemptId, ModelPhase::Measure).await, Err(error) if error.code == "gateway.replayRequired")
    );
    let admitted = admitAttempt(
        &store,
        &context,
        &prepared,
        "after-queue",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &admitted.attemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), prepared.measure(grant))
        .await
        .unwrap()
        .unwrap();
}

#[derive(Default)]
struct HttpCalls {
    chat: AtomicUsize,
    embed: AtomicUsize,
    credentials: Mutex<Vec<Option<String>>>,
}
async fn httpChat(
    axum::extract::State(calls): axum::extract::State<Arc<HttpCalls>>,
    headers: axum::http::HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> impl axum::response::IntoResponse {
    calls.chat.fetch_add(1, Ordering::SeqCst);
    calls.credentials.lock().unwrap().push(
        headers
            .get("authorization")
            .map(|value| value.to_str().unwrap().to_owned()),
    );
    assert_eq!(body["model"], "local-brain");
    (
        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":3},"completion_tokens_details":{"reasoning_tokens":1},"native_extension":{"opaque":true}}})
        ),
    )
}
async fn httpEmbed(
    axum::extract::State(calls): axum::extract::State<Arc<HttpCalls>>,
    axum::Json(body): axum::Json<Value>,
) -> axum::Json<Value> {
    calls.embed.fetch_add(1, Ordering::SeqCst);
    assert_eq!(body["input"], json!(["original evidence"]));
    axum::Json(
        json!({"model":body["model"],"data":[{"index":0,"embedding":[1.0,0.0]}],"usage":{"prompt_tokens":2}}),
    )
}
async fn http() -> (String, Arc<HttpCalls>, tokio::task::JoinHandle<()>) {
    let calls = Arc::new(HttpCalls::default());
    let router = axum::Router::new()
        .route("/v1/chat/completions", axum::routing::post(httpChat))
        .route("/v1/embeddings", axum::routing::post(httpEmbed))
        .with_state(calls.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (address, calls, server)
}
#[tokio::test]
async fn vllmChatDriverRunsUnderGatewayGrantAndStreamIsRecordedBeforeEvents() {
    let (_dir, store, context, drivers, _) = fixture().await;
    let (url, calls, server) = http().await;
    let mut target = target("chat", "local-brain");
    target.model.instance.endpoint = url;
    vllmTarget(&mut target, &drivers);
    let mut nativeRequirements = requirements();
    nativeRequirements.profiles.clear();
    persistTarget(&store, &target, &policy(), &nativeRequirements).await;
    for (metric, rate) in [("input", "0.02"), ("output", "0.04")] {
        store.publishGatewayConfiguration(&publish("prices", json!({"id":metric,"revision":1,"instance":{"id":"chat","revision":1},"metric":metric,"unit":"token","currency":"USD","pricePerUnit":rate,"effectiveFromUnixMs":0,"precision":6}))).await.unwrap();
    }
    let messages = [textMessage("user", "hello")];
    let prepared = PreparedModel::admit(
        drivers,
        &target,
        &policy(),
        &nativeRequirements,
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &messages,
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let admitted = admitAttempt(
        &store,
        &context,
        &prepared,
        "http-measure",
        GatewayPurpose::Measure,
        None,
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &admitted.attemptId,
            ModelPhase::Measure,
        )
        .await
        .unwrap();
    prepared.measure(grant).await.unwrap();
    let attempt = admitAttempt(
        &store,
        &context,
        &prepared,
        "http-generate",
        GatewayPurpose::Generate,
        Some(20),
    )
    .await;
    let grant = prepared
        .grant(
            Arc::new(store.clone()),
            &attempt.attemptId,
            ModelPhase::Generate,
        )
        .await
        .unwrap();
    let output = tokio::time::timeout(
        Duration::from_secs(2),
        prepared.generate(
            grant,
            &Events {
                store: store.clone(),
                attempt: attempt.attemptId.clone(),
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    store
        .journal("s", &context.runId)
        .commitSampling(
            &SamplingReservation {
                id: attempt.attemptId.clone(),
                tokens: 20,
            },
            &output,
        )
        .await
        .unwrap();
    let recorded = store.gatewayAttempt(&attempt.attemptId).await.unwrap();
    let usage = recorded.usage.unwrap();
    assert_eq!(usage.quantities[0].quantity.as_deref(), Some("5"));
    assert_eq!(
        usage.quantities[0].provenance,
        GatewayUsageProvenance::Reported
    );
    assert_eq!(usage.quantities[2].includedIn.as_deref(), Some("input"));
    assert_eq!(usage.quantities[3].includedIn.as_deref(), Some("output"));
    assert_eq!(
        usage.raw.unwrap()["native"]["native_extension"]["opaque"],
        true
    );
    let costs = recorded.costs.unwrap();
    assert_eq!(costs[0].provenance, "estimated");
    assert_eq!(costs[0].amount.as_deref(), Some("0.18"));
    assert_eq!(costs[0].lines.as_ref().unwrap().len(), 2);
    assert_eq!(recorded.priceSnapshot.unwrap().len(), 2);
    assert_eq!(calls.chat.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Settled
    );
    server.abort();
}
#[tokio::test]
async fn realEmbeddingAdapterPreservesServiceOwnershipFingerprintAndSharedPermit() {
    use ArmillaryCore::CapabilityDriver;
    use ArmillaryDrivers::Capabilities::OpenAiEmbeddings;
    let (_dir, store, _context, models, _) = fixture().await;
    let (url, calls, server) = http().await;
    let driver = Arc::new(OpenAiEmbeddings {
        transport: models.transport.clone(),
    });
    let caps = ArmillaryHost::Capabilities::new(
        vec![driver.clone()],
        Arc::new(store.clone()),
        models.transport.scheduler.clone(),
        store.clone(),
    )
    .unwrap();
    let instance:BackendInstance=serde_json::from_value(json!({"id":"embed","revision":1,"driver":"OpenAI-Embeddings","endpoint":url,"resourceGroup":"gpu","maxConcurrency":1,"parameters":{}})).unwrap();
    let capability:CapabilityDefinition=serde_json::from_value(json!({"id":"text.embedding","revision":1,"version":"1.0.0","inputSchema":{"type":"object","properties":{"texts":{"type":"array","items":{"type":"string"}}},"required":["texts"],"additionalProperties":false},"outputSchema":{"type":"object","required":["vectors","dimensions"]},"parametersSchema":{"type":"object","additionalProperties":false},"streaming":false,"sideEffect":"none"})).unwrap();
    let binding:CapabilityBinding=serde_json::from_value(json!({"id":"embedding","revision":1,"instance":{"id":"embed","revision":1},"capability":{"id":"text.embedding","revision":1},"model":"local-embed","parameters":{},"timeoutSeconds":10,"maxOutputBytes":4096})).unwrap();
    let resolved = ResolvedCapability {
        instance: instance.clone(),
        binding: binding.clone(),
        capability: capability.clone(),
        driverDigest: driver.implementationDigest(),
    };
    let target=GatewayFrozenCapabilityTarget{kind:"capability".into(),id:"embedding".into(),capability:resolved.clone(),instancePolicy:serde_json::from_value(json!({"id":"embed","revision":1,"instance":{"id":"embed","revision":1},"enabled":true})).unwrap()};
    store
        .publishConfig("instances", 0, json!(instance))
        .await
        .unwrap();
    store
        .publishConfig("capabilities", 0, json!(capability))
        .await
        .unwrap();
    store
        .publishConfig("capabilityBindings", 0, json!(binding))
        .await
        .unwrap();
    store
        .publishGatewayConfiguration(&publish("instancePolicies", json!(target.instancePolicy)))
        .await
        .unwrap();
    let spec = ArmillaryCore::MemoryIndexContracts::EmbeddingSpec::fromResolved(&resolved, 2).unwrap();
    let nativeRequirements:GatewayNativeRequirements=serde_json::from_value(json!({"capabilities":["text.embedding"],"profiles":[],"continuationFormats":[],"embeddingFingerprint":spec.fingerprint})).unwrap();
    let input = json!({"texts":["original evidence"]});
    let cancel = tokio_util::sync::CancellationToken::new();
    let prepared = PreparedCapability::admit(
        caps.clone(),
        &target,
        &policy(),
        &nativeRequirements,
        CapabilityInput {
            context: None,
            cancel: &cancel,
            value: &input,
        },
    )
    .unwrap();
    let mut wrong = target.clone();
    wrong.capability.binding.model = Some("different-model".into());
    assert!(
        matches!(PreparedCapability::admit(caps.clone(),&wrong,&policy(),&nativeRequirements,CapabilityInput{context:None,cancel:&cancel,value:&input}),Err(error) if rejection(&error)==GatewayRejection::EmbeddingFingerprint)
    );
    wrong.id = "wrong".into();
    wrong.capability.binding.id = "other-embedding".into();
    let targets = vec![
        GatewayFrozenTarget::Capability(target.clone()),
        GatewayFrozenTarget::Capability(wrong),
    ];
    let route: GatewayRoute = serde_json::from_value(json!({"id":"embedding-route","revision":1,"enabled":true,"aliases":[],"strategy":"priority","policy":{"id":"local","revision":1},"requirements":nativeRequirements,"candidates":targets.iter().map(|target|json!({"id":targetId(target),"target":targetIdentity(target).target,"priority":0,"weight":1})).collect::<Vec<_>>()})).unwrap();
    let pool = admitCapabilityRoute(
        caps,
        &GatewayRouteSnapshot {
            route,
            policy: policy(),
            targets,
        },
        CapabilityInput {
            context: None,
            cancel: &cancel,
            value: &input,
        },
    )
    .unwrap();
    assert_eq!(pool.prepared.len(), 1);
    assert_eq!(
        pool.admissions[1].rejection,
        Some(GatewayRejection::EmbeddingFingerprint)
    );
    assert_eq!(
        pool.effectiveRequestDigests()["embedding"],
        prepared.effectiveRequestDigest()
    );
    let call=CallSpec{selectionId: None,intent:serde_json::from_value(json!({"callId":"embedding-job","owner":{"kind":"host","operationId":"index-operation"},"consumer":"memory.index","purpose":"embed","requestDigest":prepared.requestDigest(),"createdAtUnixMs":1000})).unwrap(),route:None,fixedTarget:Some(prepared.target().clone())};
    store.acceptGatewayCall(&call).await.unwrap();
    let decision:GatewayRouteDecision=serde_json::from_value(json!({"callId":"embedding-job","attemptId":"embedding-attempt","consumer":"memory.index","target":prepared.target(),"instancePolicy":{"id":"embed","revision":1},"selectionOrdinal":0,"candidates":[{"candidateId":"embedding","state":"selected"}],"decidedAtUnixMs":1000})).unwrap();
    let attempt = store
        .prepareGatewayAttempt(&Admission {
            decision,
            effectiveRequestDigest: Some(prepared.effectiveRequestDigest().into()),
            estimates: vec![],
            bound: None,
            execution: None,
        })
        .await
        .unwrap();
    let grant = prepared
        .grant(Arc::new(store.clone()), &attempt.attemptId)
        .await
        .unwrap();
    let output = tokio::time::timeout(Duration::from_secs(2), prepared.invoke(grant))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(spec.vectors(&output.data, 1).unwrap(), vec![vec![1.0, 0.0]]);
    let usage = store
        .gatewayAttempt(&attempt.attemptId)
        .await
        .unwrap()
        .usage
        .unwrap();
    assert_eq!(usage.quantities[0].quantity.as_deref(), Some("2"));
    assert_eq!(
        usage.quantities[0].provenance,
        GatewayUsageProvenance::Reported
    );
    assert_eq!(calls.embed.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Settled
    );
    assert_eq!(
        store
            .gatewayResponse(&attempt.attemptId)
            .await
            .unwrap()
            .unwrap()
            .payload["usage"]["prompt_tokens"],
        2
    );
    server.abort();
}
#[tokio::test]
async fn nativeContinuationStaysWithItsOriginAndUnofferedControlsAreNotApplied() {
    let (_dir, store, context, drivers, _) = fixture().await;
    let firstTarget = target("a", "brain");
    let secondTarget = target("b", "brain");
    let mut selected = context.clone();
    selected.snapshot.instance = firstTarget.model.instance.clone();
    selected.snapshot.binding = firstTarget.model.binding.clone();
    let responses = ArmillaryCore::Native::NativeResponses::new(Arc::new(store));
    let payload: NativeResponsePayload = serde_json::from_value(
        json!({"version":"1","response":"{\"signature\":\"opaque\"}","events":[],"continuation":{"state":"server-side"}}),
    )
    .unwrap();
    let message = responses
        .capture(
            &selected.inference(),
            textMessage("assistant", "saved"),
            "fixture.native",
            &payload,
        )
        .await
        .unwrap();
    assert!(
        PreparedModel::admit(
            drivers.clone(),
            &firstTarget,
            &policy(),
            &requirements(),
            ModelInput {
                owner: ArmillaryCore::InferenceOwner::Session(&context),
                messages: std::slice::from_ref(&message),
                tools: &[],
                remaining: 20
            }
        )
        .is_ok()
    );
    assert!(
        matches!(PreparedModel::admit(drivers.clone(),&secondTarget,&policy(),&requirements(),ModelInput { owner: ArmillaryCore::InferenceOwner::Session(&context),messages:&[message],tools:&[],remaining:20}),Err(error) if rejection(&error)==GatewayRejection::Continuation)
    );
    // A control the candidate does not offer is recorded as unapplied and
    // leaves the request as it would be without it.
    let plain = PreparedModel::admit(
        drivers.clone(),
        &firstTarget,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&context),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    let mut forbidden = context;
    forbidden.modelControls = Some(serde_json::from_value(json!({"escape":"model"})).unwrap());
    let unapplied = PreparedModel::admit(
        drivers,
        &firstTarget,
        &policy(),
        &requirements(),
        ModelInput {
            owner: ArmillaryCore::InferenceOwner::Session(&forbidden),
            messages: &[],
            tools: &[],
            remaining: 20,
        },
    )
    .unwrap();
    assert_eq!(
        unapplied.effectiveRequestDigest(),
        plain.effectiveRequestDigest()
    );
}

#[path = "Gateway/Queue.rs"]
mod Queue;

#[path = "Gateway/Resilience.rs"]
mod Resilience;

#[path = "Gateway/Accounts.rs"]
mod Accounts;
