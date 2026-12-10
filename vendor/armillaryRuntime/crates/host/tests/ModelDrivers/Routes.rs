use super::*;
use ArmillaryCore::Gateway::GatewayConfigurationStore;

pub(super) async fn publish(host: &Host, kind: &str, value: Value) {
    host.store.publishGatewayConfiguration(&serde_json::from_value(json!({"operationId":id(),"expectedRevision":value["revision"].as_u64().unwrap()-1,"configuration":{"kind":kind,"value":value}})).unwrap()).await.unwrap();
}
struct Fixture {
    _dir: tempfile::TempDir,
    host: Arc<Host>,
    evidence: Arc<Evidence>,
    session: String,
}
impl Fixture {
    async fn new(native: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config: HostConfig = serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()},"readDescription":"Read text."})).unwrap();
        let evidence = Arc::new(Evidence::default());
        let host = Host::open(config, extensions(&evidence)).await.unwrap();
        if native {
            *evidence.responses.lock().await = Some(Arc::new(
                ArmillaryCore::Native::NativeResponses::new(Arc::new(host.store.clone())),
            ));
        }
        for (id, driver, window) in [("a", "fixtureMain", 8192), ("b", "fixtureChild", 32768)] {
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":id,"revision":1,"driver":driver,"endpoint":"http://127.0.0.1:1","resourceGroup":"shared","maxConcurrency":1,"parameters":{}})).await.unwrap();
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":id,"revision":1,"instance":{"id":id,"revision":1},"providerModel":id,"contextTokens":window,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{"future_setting":{"nested":[false,null,0]},"top_k":17},"recipe":{"version":"1","profile":"agent","controls":{"topK":{"kind":"integer","minimum":1,"maximum":100,"default":17,"path":"/top_k"}}}})).await.unwrap();
            publish(&host,"instancePolicies",json!({"id":id,"revision":1,"instance":{"id":id,"revision":1},"enabled":true})).await;
        }
        publish(&host,"policies",json!({"id":"p","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":1000,"maxQueued":16})).await;
        publish(&host,"routes",json!({"id":"pool","revision":1,"enabled":true,"aliases":[],"strategy":"roundRobin","policy":{"id":"p","revision":1},"requirements":{"capabilities":["chat"],"profiles":["agent"],"continuationFormats":[]},"candidates":[{"id":"a","target":{"kind":"model","reference":{"id":"a","revision":1}},"priority":0,"weight":1},{"id":"b","target":{"kind":"model","reference":{"id":"b","revision":1}},"priority":0,"weight":1}]})).await;
        host.publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "prompts",
            0,
            json!({"id":"summary","revision":1,"content":"Summarize evidence.","variables":[]}),
        )
        .await
        .unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"r","revision":1,"modelRoute":{"id":"pool","revision":1},"prompts":{"system":{"mode":"none"},"compact":{"mode":"reference","reference":{"id":"summary","revision":1}}},"compaction":{"keepRecentRounds":0,"maxSummaryTokens":128},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":8,"maxOutputTokens":4096,"timeoutSeconds":30}})).await.unwrap();
        for id in ["alice", "bob", "owner", "someoneElse"] {
            host.createPrincipal(
                &ArmillaryHost::Caller::LocalOwner,
                serde_json::from_value(json!({"id":id,"name":id,"access":{"scopes":["configuration:read","calls:write","sessions:write"],
                    "grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}}}))
                .unwrap(),
            )
            .await
            .unwrap();
        }
        let session = host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                    .unwrap(),
            )
            .await
            .unwrap()
            .id;
        Self {
            _dir: dir,
            host,
            evidence,
            session,
        }
    }
    async fn run(&self, key: &str, input: Value) -> RunView {
        let run = self
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &self.session,
                key,
                serde_json::from_value(input).unwrap(),
            )
            .await
            .unwrap();
        wait(&self.host, &self.session, &run.id, false).await;
        run
    }
    async fn attempts(&self) -> Vec<GatewayAttempt> {
        self.host
            .store
            .gatewayUsage(
                &serde_json::from_value(
                    json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":100}),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|value| value.attempt)
            .collect()
    }
}

#[tokio::test]
async fn anEnrolledModelRequiresAnEnabledChatRouteEvenForTheLocalOwner() {
    let fixture = Fixture::new(false).await;
    let host = &fixture.host;
    let mut recipe = host.store.config("recipes", "r", 1).await.unwrap();
    recipe["id"] = json!("Unrouted");
    recipe.as_object_mut().unwrap().remove("modelRoute");
    recipe["modelBinding"] = json!({"id":"a","revision":1});
    assert_eq!(
        host.publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "recipes",
            0,
            recipe.clone()
        )
        .await
        .unwrap_err()
        .code,
        "gateway.modelRoute"
    );
    // Pre-upgrade records remain readable, but cannot start inference by binding.
    host.store
        .publishConfig("recipes", 0, recipe.clone())
        .await
        .unwrap();
    assert_eq!(
        host.createSession(
            &ArmillaryHost::Caller::LocalOwner,
            serde_json::from_value(
                json!({"recipe":{"id":"Unrouted","revision":1},"workspaceId":"w"})
            )
            .unwrap()
        )
        .await
        .unwrap_err()
        .code,
        "gateway.modelRoute"
    );
    recipe.as_object_mut().unwrap().remove("modelBinding");
    recipe["id"] = json!("DisabledRoute");
    let reference = VersionRef {
        id: "pool".into(),
        revision: 1,
    };
    let GatewayConfiguration::Routes(existing) = host
        .store
        .gatewayConfiguration("routes", &reference)
        .await
        .unwrap()
    else {
        panic!()
    };
    let mut disabled = json!(existing.value);
    disabled["enabled"] = json!(false);
    disabled["revision"] = json!(2);
    publish(host, "routes", disabled).await;
    recipe["modelRoute"] = json!({"id":"pool","revision":2});
    assert_eq!(
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 0, recipe)
            .await
            .unwrap_err()
            .code,
        "gateway.routeDisabled"
    );
    let mut agent = json!({"id":"Helper","revision":1,"modelBinding":{"id":"a","revision":1},"prompt":{"mode":"none"},"tools":[],"delegates":[],"budget":{"maxTurns":1,"maxOutputTokens":64,"maxTokensPerTurn":64,"timeoutSeconds":5}});
    assert_eq!(
        host.publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "agents",
            0,
            agent.clone()
        )
        .await
        .unwrap_err()
        .code,
        "gateway.modelRoute"
    );
    agent.as_object_mut().unwrap().remove("modelBinding");
    agent["modelRoute"] = json!({"id":"pool","revision":1});
    assert_eq!(
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "agents", 0, agent)
            .await
            .unwrap_err()
            .code,
        "gateway.routeDisabled"
    );
    assert!(fixture.evidence.calls.lock().await.is_empty());
    fixture.host.stop().await;
}

#[tokio::test]
async fn sessionRotatesOncePerTurnAndMetersTheExactNativeTarget() {
    let fixture = Fixture::new(false).await;
    for index in 0..2 {
        fixture
            .run(
                &format!("r{index}"),
                json!({"input":"hello","controls":{"topK":23}}),
            )
            .await;
    }
    let attempts = fixture.attempts().await;
    let generated: Vec<_> = attempts
        .iter()
        .filter(|attempt| attempt.decision.consumer == "deferent.generate")
        .collect();
    assert_eq!(generated.len(), 2);
    assert_eq!(
        generated
            .iter()
            .map(|attempt| attempt.decision.selectionOrdinal)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(
        generated
            .iter()
            .map(|attempt| attempt.decision.target.instance.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    for attempt in &generated {
        let selection = fixture
            .host
            .store
            .modelSelection(attempt.decision.selectionId.as_deref().unwrap())
            .await
            .unwrap();
        let group: Vec<_> = attempts
            .iter()
            .filter(|member| member.decision.selectionId == attempt.decision.selectionId)
            .collect();
        assert!(group.len() >= 2);
        for member in group {
            assert_eq!(
                member.decision.target,
                selection.choice.as_ref().unwrap().target
            );
            assert_eq!(member.decision.selectionOrdinal, selection.ordinal);
        }
    }
    let calls = fixture.evidence.calls.lock().await;
    for call in calls.iter().filter(|call| call["kind"] == "infer") {
        assert_eq!(
            call["parameters"]["future_setting"]["nested"],
            json!([false, null, 0])
        );
        assert_eq!(call["effective"]["top_k"], 23);
    }
    drop(calls);
    fixture.host.stop().await;
}

#[tokio::test]
async fn nativeExactContinuationKeepsItsOriginDespiteRoundRobinOrdinal() {
    let fixture = Fixture::new(true).await;
    fixture.run("one", json!({"input":"hello"})).await;
    fixture.run("two", json!({"input":"continue"})).await;
    let attempts = fixture.attempts().await;
    let generated: Vec<_> = attempts
        .iter()
        .filter(|attempt| attempt.decision.consumer == "deferent.generate")
        .collect();
    assert_eq!(generated.len(), 2);
    assert_eq!(generated[1].decision.selectionOrdinal, 1);
    assert_eq!(generated[1].decision.target.instance.id, "a");
    assert!(
        generated[1]
            .decision
            .candidates
            .iter()
            .any(|candidate| candidate.candidateId == "b"
                && candidate.state == GatewayCandidateState::Rejected)
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn manualCompactionUsesItsSelectedWindowAndPersistsTheSelection() {
    let fixture = Fixture::new(false).await;
    fixture
        .run("one", json!({"input":"long evidence ".repeat(100)}))
        .await;
    let run = fixture
        .run("compact", json!({"input":"/compact","compaction":{}}))
        .await;
    let snapshot = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &fixture.session)
        .await
        .unwrap();
    let checkpoint = &snapshot["compaction"];
    // Read the typed persisted checkpoint through its journal projection as well.
    let attempts = fixture.attempts().await;
    let summary = attempts
        .iter()
        .find(|attempt| attempt.decision.consumer == "deferent.summarize")
        .unwrap();
    let call = fixture
        .host
        .store
        .gatewayCall(&summary.callId)
        .await
        .unwrap();
    assert!(
        matches!(call.spec.intent.owner,GatewayCallOwner::Run(ref owner) if owner.runId==run.id)
    );
    assert_eq!(summary.decision.target.instance.id, "b");
    assert_eq!(summary.decision.selectionOrdinal, 1);
    assert_eq!(
        checkpoint["modelSelectionId"],
        json!(summary.decision.selectionId)
    );
    assert_eq!(checkpoint["before"]["configuredContextTokens"], 32768);
    assert_eq!(checkpoint["after"]["binding"]["id"], "b");
    fixture.host.stop().await;
}

#[tokio::test]
async fn newInstancePolicyDoesNotRewriteFrozenSessionAndDisabledCandidateIsExcluded() {
    let fixture = Fixture::new(false).await;
    publish(&fixture.host,"instancePolicies",json!({"id":"a","revision":2,"instance":{"id":"a","revision":1},"enabled":false})).await;
    fixture.run("one", json!({"input":"hello"})).await;
    let snapshot = fixture
        .host
        .store
        .sessionSnapshot(&fixture.session)
        .await
        .unwrap();
    assert_eq!(
        snapshot.gatewayRoutes.unwrap()["a@1"]
            .targets
            .iter()
            .find_map(|target| match target {
                GatewayFrozenTarget::Model(target) if target.id == "a" =>
                    Some(target.instancePolicy.revision),
                _ => None,
            }),
        Some(1)
    );
    let attempts = fixture.attempts().await;
    assert!(
        attempts
            .iter()
            .all(|attempt| attempt.decision.target.instance.id == "b")
    );
    assert!(attempts.iter().all(|attempt| {
        attempt.decision.candidates.iter().any(|candidate| {
            candidate.candidateId == "a" && candidate.reason == Some(GatewayRejection::Disabled)
        })
    }));
    fixture.host.stop().await;
}

#[tokio::test]
async fn automaticSummaryReservesSelectedModelBudgetAndGenerationKeepsTheSameChoice() {
    let mut fixture = Fixture::new(false).await;
    let mut binding = fixture.host.store.config("bindings", "b", 1).await.unwrap();
    binding["revision"] = json!(2);
    binding["contextTokens"] = json!(4096);
    binding["maxOutputTokens"] = json!(768);
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings", 1, binding)
        .await
        .unwrap();
    let GatewayConfiguration::Routes(routeConfig) = fixture
        .host
        .store
        .gatewayConfiguration(
            "routes",
            &VersionRef {
                id: "pool".into(),
                revision: 1,
            },
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    let mut route = json!(routeConfig.value);
    route["revision"] = json!(2);
    route["candidates"][1]["target"]["reference"]["revision"] = json!(2);
    publish(&fixture.host, "routes", route).await;
    let mut recipe = fixture.host.store.config("recipes", "r", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["modelRoute"]["revision"] = json!(2);
    recipe["compaction"] = json!({"keepRecentRounds":1,"maxSummaryTokens":700,"automatic":{"headroomTokens":1500,"maxAttemptsPerRun":2,"maxConsecutiveFailures":2}});
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    fixture.session = fixture
        .host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":2},"workspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .id;
    fixture
        .run(
            "one",
            json!({"input":"Detailed original evidence. ".repeat(340)}),
        )
        .await;
    fixture.run("two", json!({"input":"continue"})).await;
    let attempts = fixture.attempts().await;
    let summary = attempts
        .iter()
        .find(|attempt| attempt.decision.consumer == "deferent.summarize")
        .expect("automatic summary");
    let generated = attempts
        .iter()
        .find(|attempt| {
            attempt.decision.consumer == "deferent.generate"
                && attempt.decision.selectionId == summary.decision.selectionId
        })
        .unwrap();
    assert_eq!(summary.decision.target, generated.decision.target);
    assert_eq!(summary.decision.target.instance.id, "b");
    let state = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &fixture.session)
        .await
        .unwrap();
    assert_eq!(state["compaction"]["trigger"], "automatic");
    assert_eq!(
        state["compaction"]["before"]["configuredContextTokens"],
        4096
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn recipeRoutesRejectDuplicateAndUnrelatedAnchorsBeforeSessionCreation() {
    let fixture = Fixture::new(false).await;
    let original = fixture.host.store.config("recipes", "r", 1).await.unwrap();
    for (revision, duplicate) in [(2, true), (3, false)] {
        let mut recipe = original.clone();
        recipe["revision"] = json!(revision);
        recipe["modelRoutes"] =
            json!([{"modelBinding":{"id":"b","revision":1},"route":{"id":"pool","revision":1}}]);
        if duplicate {
            recipe["modelBindings"] = json!({"helper":{"id":"b","revision":1}});
            let copy = recipe["modelRoutes"][0].clone();
            recipe["modelRoutes"].as_array_mut().unwrap().push(copy);
        } else {
            recipe["modelRoutes"][0]["modelBinding"]["id"] = json!("unrelated");
        }
        fixture
            .host
            .publishConfig(
                &ArmillaryHost::Caller::LocalOwner,
                "recipes",
                revision - 1,
                recipe,
            )
            .await
            .unwrap();
        assert_eq!(
            fixture
                .host
                .createSession(
                    &ArmillaryHost::Caller::LocalOwner,
                    serde_json::from_value(
                        json!({"recipe":{"id":"r","revision":revision},"workspaceId":"w"})
                    )
                    .unwrap()
                )
                .await
                .unwrap_err()
                .code,
            "gateway.modelRoute"
        );
    }
    fixture.host.stop().await;
}

#[tokio::test]
async fn auxiliaryRouteDoesNotInheritDeferentsCompactionWindowPolicy() {
    let fixture = Fixture::new(false).await;
    let mut recipe = fixture.host.store.config("recipes", "r", 1).await.unwrap();
    recipe["revision"] = json!(2);
    crate::ModelRoutes::single(&fixture.host.store, "b", 1).await;
    recipe["modelRoute"] = json!({"id":"b","revision":1});
    recipe["modelRoutes"] =
        json!([{"modelBinding":{"id":"a","revision":1},"route":{"id":"pool","revision":1}}]);
    recipe["modelBindings"] = json!({"helper":{"id":"a","revision":1}});
    // Valid for the 32768-token main model; the auxiliary 8192-token candidate
    // never runs Deferent's automatic compaction and must not constrain it.
    recipe["compaction"] = json!({"keepRecentRounds":1,"maxSummaryTokens":128,"automatic":{"headroomTokens":9000,"maxAttemptsPerRun":2,"maxConsecutiveFailures":2}});
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    fixture
        .host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":2},"workspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    fixture.host.stop().await;
}

impl Fixture {
    /// Publishes a copy of the fixture Recipe under `id` with `changes` applied.
    async fn recipe(&self, id: &str, changes: Value) {
        let mut recipe = self.host.store.config("recipes", "r", 1).await.unwrap();
        recipe["id"] = json!(id);
        for (key, value) in changes.as_object().unwrap() {
            recipe[key] = value.clone();
        }
        self.host
            .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 0, recipe)
            .await
            .unwrap();
    }
    async fn session(&self, request: Value) -> ArmillaryCore::Result<SessionView> {
        self.host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                serde_json::from_value(request).unwrap(),
            )
            .await
    }
    async fn effectiveTopK(&self, session: &str, key: &str, input: Value) -> Value {
        let before = self.evidence.calls.lock().await.len();
        let run = self
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                session,
                key,
                serde_json::from_value(input).unwrap(),
            )
            .await
            .unwrap();
        wait(&self.host, session, &run.id, false).await;
        let calls = self.evidence.calls.lock().await;
        calls[before..]
            .iter()
            .find(|call| call["kind"] == "infer" && call["summary"] == false)
            .unwrap()["effective"]["top_k"]
            .clone()
    }
}

#[tokio::test]
async fn clientsChooseAnOfferedRouteAndItsControlsLayerUnderRunValues() {
    let fixture = Fixture::new(false).await;
    fixture
        .recipe("chooser", json!({"modelSelection":{"routes":["pool"]}}))
        .await;
    crate::ModelRoutes::single(&fixture.host.store, "b", 1).await;
    for (request, code) in [
        (
            json!({"recipe":{"id":"r","revision":1},"workspaceId":"w","model":"b"}),
            "session.modelNotSelectable",
        ),
        (
            json!({"recipe":{"id":"chooser","revision":1},"workspaceId":"w","model":"absent"}),
            "session.modelNotSelectable",
        ),
        (
            json!({"recipe":{"id":"chooser","revision":1},"workspaceId":"w","model":"pool","controls":{"topK":500}}),
            "controls.invalid",
        ),
        (
            json!({"recipe":{"id":"chooser","revision":1},"workspaceId":"w","model":"pool","controls":{"seed":1}}),
            "controls.unknown",
        ),
    ] {
        assert_eq!(fixture.session(request).await.unwrap_err().code, code);
    }
    let view = fixture
        .session(json!({"recipe":{"id":"chooser","revision":1},"workspaceId":"w","model":"pool@1","controls":{"topK":30}}))
        .await
        .unwrap();
    assert_eq!(json!(view.model), json!({"id":"pool","revision":1}));
    assert_eq!(view.lifetime, SessionLifetime::Persistent);
    assert_eq!(
        fixture
            .effectiveTopK(&view.id, "first", json!({"input":"hello"}))
            .await,
        30
    );
    assert_eq!(
        fixture
            .effectiveTopK(
                &view.id,
                "second",
                json!({"input":"again","controls":{"topK":40}})
            )
            .await,
        40
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn pinnedControlsWinAndAreClosedToClients() {
    let fixture = Fixture::new(false).await;
    fixture
        .recipe(
            "pinned",
            json!({"modelSelection":{"routes":["pool"]},"pinnedControls":{"topK":5}}),
        )
        .await;
    let refused = fixture
        .session(
            json!({"recipe":{"id":"pinned","revision":1},"workspaceId":"w","controls":{"topK":30}}),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "controls.unknown");
    let view = fixture
        .session(json!({"recipe":{"id":"pinned","revision":1},"workspaceId":"w","model":"pool"}))
        .await
        .unwrap();
    assert_eq!(
        fixture
            .effectiveTopK(&view.id, "first", json!({"input":"hello"}))
            .await,
        5
    );
    let mut invalid = fixture.host.store.config("recipes", "r", 1).await.unwrap();
    invalid["id"] = json!("badPin");
    invalid["pinnedControls"] = json!({"topK": 500});
    assert_eq!(
        fixture
            .host
            .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 0, invalid)
            .await
            .unwrap_err()
            .code,
        "controls.invalid"
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn aRecipeRunClosesItsSessionAndReplaysItsReceipt() {
    let fixture = Fixture::new(false).await;
    fixture
        .recipe("chooser", json!({"modelSelection":{"routes":["pool"]}}))
        .await;
    let request = || {
        serde_json::from_value::<RecipeRunRequest>(
            json!({"workspaceId":"w","model":"pool","controls":{"topK":12},"run":{"input":"hello"}}),
        )
        .unwrap()
    };
    let catalog = fixture
        .host
        .recipes(&principal("owner"), None)
        .await
        .unwrap();
    let chooser = catalog
        .items
        .iter()
        .find(|item| item.recipe.id == "chooser")
        .unwrap();
    assert_eq!(chooser.selectableModels, ["pool"]);
    assert_eq!(
        fixture
            .host
            .recipe(&principal("owner"), "chooser")
            .await
            .unwrap(),
        *chooser
    );
    let first = fixture
        .host
        .runRecipe(&principal("owner"), "chooser", "once", request())
        .await
        .unwrap();
    wait(&fixture.host, &first.sessionId, &first.run.id, false).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let view = loop {
        let view = fixture.host.store.session(&first.sessionId).await.unwrap();
        if view.state == SessionState::Closed || std::time::Instant::now() > deadline {
            break view;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(view.state, SessionState::Closed);
    assert_eq!(view.lifetime, SessionLifetime::Run);
    assert_eq!(json!(view.controls), json!({"topK":12}));
    let replay = fixture
        .host
        .runRecipe(&principal("owner"), "chooser", "once", request())
        .await
        .unwrap();
    assert_eq!(replay.sessionId, first.sessionId);
    assert_eq!(replay.run.id, first.run.id);
    let other = fixture
        .host
        .runRecipe(&principal("someoneElse"), "chooser", "once", request())
        .await
        .unwrap();
    assert_ne!(other.sessionId, first.sessionId);
    wait(&fixture.host, &other.sessionId, &other.run.id, false).await;
    let calls = fixture.evidence.calls.lock().await;
    assert!(
        calls
            .iter()
            .filter(|call| call["kind"] == "infer" && call["summary"] == false)
            .all(|call| call["effective"]["top_k"] == 12)
    );
    drop(calls);
    fixture.host.stop().await;
}

/// A principal holding every scope and grant.
fn principal(id: &str) -> ArmillaryHost::Caller {
    ArmillaryHost::Caller::Principal {
        keyId: None, id: id.into(),
        access: serde_json::from_value(json!({"scopes":["configuration:read","calls:write","sessions:write"],
            "grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}})).unwrap(),
    }
}

async fn settled(host: &Host, principal: &str, id: &str) -> ModelCall {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let call = host
            .modelCall(&self::principal(principal), id)
            .await
            .unwrap();
        if !matches!(
            call.status,
            ModelCallStatus::Queued | ModelCallStatus::Running
        ) || std::time::Instant::now() > deadline
        {
            return call;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn aClientCallRunsOnAChosenCandidateWithItsControlsAndStaysWithItsPrincipal() {
    let fixture = Fixture::new(false).await;
    let host = &fixture.host;
    let models = host.models(&principal("alice"), None).await.unwrap();
    let pool = models
        .items
        .iter()
        .find(|model| model.model == "pool")
        .unwrap();
    assert_eq!(
        json!(pool.controls["topK"]),
        json!({"kind":"integer","minimum":1.0,"maximum":100.0,"default":17})
    );
    assert_eq!(pool.maxOutputTokens, 512);
    let request = |text: &str, controls: Value| {
        serde_json::from_value::<ModelCallRequest>(json!({
            "system": "Answer briefly.",
            "messages": [{"role":"user","blocks":[{"kind":"text","text":text}]}],
            "controls": controls,
            "maxOutputTokens": 64
        }))
        .unwrap()
    };
    for (model, body, code) in [
        ("absent", request("hello", json!({})), "model.notFound"),
        (
            "pool",
            request("hello", json!({"topK": 500})),
            "controls.invalid",
        ),
        (
            "pool",
            request("hello", json!({"seed": 1})),
            "controls.unknown",
        ),
    ] {
        assert_eq!(
            host.createModelCall(&principal("alice"), model, "bad", body)
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    let accepted = host
        .createModelCall(
            &principal("alice"),
            "pool",
            "first",
            request("hello", json!({"topK": 9})),
        )
        .await
        .unwrap();
    assert_eq!(accepted.status, ModelCallStatus::Queued);
    assert_eq!(
        json!(accepted.model.route),
        json!({"id":"pool","revision":1})
    );
    let call = settled(host, "alice", &accepted.id).await;
    assert_eq!(call.status, ModelCallStatus::Completed, "{:?}", call.error);
    assert!(call.output.is_some());
    assert!(call.usage.is_some());
    let replay = host
        .createModelCall(
            &principal("alice"),
            "pool",
            "first",
            request("hello", json!({"topK": 9})),
        )
        .await
        .unwrap();
    assert_eq!(replay.id, accepted.id);
    assert_eq!(
        host.createModelCall(
            &principal("alice"),
            "pool",
            "first",
            request("changed", json!({"topK": 9}))
        )
        .await
        .unwrap_err()
        .code,
        "idempotency.conflict"
    );
    assert_eq!(
        host.modelCall(&principal("bob"), &accepted.id)
            .await
            .unwrap_err()
            .code,
        "call.notFound"
    );
    assert!(
        host.modelCalls(&principal("bob"), None, 10)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert_eq!(
        host.modelCalls(&principal("alice"), None, 10)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    let kinds: Vec<_> = host
        .modelCallEvents(&principal("alice"), &accepted.id, 0)
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.kind)
        .collect();
    assert_eq!(kinds, ["call.accepted", "call.accepted", "call.completed"]);
    assert!(
        host.modelCallDeltas(&principal("alice"), &accepted.id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        host.modelCallDeltas(&principal("bob"), &accepted.id)
            .await
            .unwrap_err()
            .code,
        "call.notFound"
    );
    let calls = fixture.evidence.calls.lock().await;
    let infer = calls
        .iter()
        .find(|call| call["kind"] == "infer" && call["system"] == "Answer briefly.")
        .unwrap();
    assert_eq!(infer["effective"]["top_k"], 9);
    drop(calls);
    let attempts = fixture.attempts().await;
    assert!(
        attempts
            .iter()
            .any(|attempt| attempt.decision.consumer == "client.generate")
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn aContinuationKeepsItsCandidateAndReplaysTheConversation() {
    let fixture = Fixture::new(false).await;
    let host = &fixture.host;
    let ask = |text: &str, after: Option<&str>| {
        let mut body = json!({"messages":[{"role":"user","blocks":[{"kind":"text","text":text}]}]});
        if let Some(after) = after {
            body["after"] = json!(after);
        }
        serde_json::from_value::<ModelCallRequest>(body).unwrap()
    };
    let first = host
        .createModelCall(
            &principal("alice"),
            "pool",
            "one",
            ask("first question", None),
        )
        .await
        .unwrap();
    assert_eq!(
        settled(host, "alice", &first.id).await.status,
        ModelCallStatus::Completed
    );
    // Round robin would move a fresh call to the other candidate.
    let fresh = host
        .createModelCall(&principal("alice"), "pool", "fresh", ask("unrelated", None))
        .await
        .unwrap();
    assert_ne!(fresh.model.candidate, first.model.candidate);
    settled(host, "alice", &fresh.id).await;
    let second = host
        .createModelCall(
            &principal("alice"),
            "pool",
            "two",
            ask("second question", Some(&first.id)),
        )
        .await
        .unwrap();
    assert_eq!(second.model.candidate, first.model.candidate);
    assert_eq!(second.after.as_deref(), Some(first.id.as_str()));
    assert_eq!(
        settled(host, "alice", &second.id).await.status,
        ModelCallStatus::Completed
    );
    let calls = fixture.evidence.calls.lock().await;
    let replayed = calls
        .iter()
        .rev()
        .find(|call| call["kind"] == "infer" && call["summary"] == false)
        .unwrap();
    let texts: Vec<_> = replayed["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| {
            (
                message["role"].as_str().unwrap().to_string(),
                message["blocks"][0]["text"].clone(),
            )
        })
        .collect();
    assert_eq!(texts.len(), 3);
    assert_eq!(texts[0].1, "first question");
    assert_eq!(texts[1].0, "assistant");
    assert_eq!(texts[2].1, "second question");
    drop(calls);
    for (principal, after, code) in [
        ("bob", first.id.as_str(), "call.notFound"),
        ("alice", "call_absent", "call.notFound"),
    ] {
        assert_eq!(
            host.createModelCall(
                &self::principal(principal),
                "pool",
                "x",
                ask("again", Some(after))
            )
            .await
            .unwrap_err()
            .code,
            code
        );
    }
    fixture.host.stop().await;
}

#[tokio::test]
async fn aPreviewCompilesEveryCandidateWithFieldSourcesAndNoCall() {
    let fixture = Fixture::new(false).await;
    let host = &fixture.host;
    let body = serde_json::from_value::<ModelCallRequest>(json!({
        "messages": [{"role":"user","blocks":[{"kind":"text","text":"hello"}]}],
        "controls": {"topK": 9},
        "maxOutputTokens": 64
    }))
    .unwrap();
    let preview = host
        .previewModelCall(&principal("alice"), "pool", body.clone())
        .await
        .unwrap();
    assert_eq!(
        preview
            .candidates
            .iter()
            .map(|candidate| candidate.candidate.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    for candidate in &preview.candidates {
        assert!(candidate.conflicts.is_empty(), "{:?}", candidate.conflicts);
        let request = candidate.request.as_ref().unwrap();
        assert_eq!(request["top_k"], 9);
        assert_eq!(request["max_tokens"], 64);
        let source = |path: &str| {
            candidate
                .fields
                .iter()
                .find(|field| field.path == path)
                .map(|field| field.source.as_str())
        };
        assert_eq!(source("/top_k"), Some("control"));
        assert_eq!(source("/future_setting/nested"), Some("recipe"));
        assert_eq!(source("/model"), Some("runtime"));
        assert_eq!(source("/max_tokens"), Some("runtime"));
    }
    // A caller that may not read configuration sees no native request.
    let reader = ArmillaryHost::Caller::Principal {
        keyId: None, id: "reader".into(),
        access: serde_json::from_value(json!({"scopes":["models:read"],
            "grants":{"models":{"kind":"ids","ids":["pool"]},"recipes":{"kind":"ids","ids":[]},"workspaces":{"kind":"ids","ids":[]}}})).unwrap(),
    };
    let hidden = host
        .previewModelCall(&reader, "pool", body.clone())
        .await
        .unwrap();
    assert!(
        hidden
            .candidates
            .iter()
            .all(|candidate| candidate.request.is_none())
    );
    assert!(
        host.modelCalls(&principal("alice"), None, 10)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert!(fixture.attempts().await.is_empty());
    fixture.host.stop().await;
}

#[tokio::test]
async fn grantsBoundWhatACallerReachesAndEveryDispatchRechecksThePrincipal() {
    let fixture = Fixture::new(false).await;
    let host = &fixture.host;
    let access: PrincipalAccess = serde_json::from_value(json!({"scopes":["models:read","calls:write","sessions:write"],
        "grants":{"models":{"kind":"ids","ids":["pool"]},"recipes":{"kind":"ids","ids":["r"]},"workspaces":{"kind":"ids","ids":["w"]}}})).unwrap();
    host.createPrincipal(
        &ArmillaryHost::Caller::LocalOwner,
        serde_json::from_value(json!({"id":"carol","name":"Carol","access":access})).unwrap(),
    )
    .await
    .unwrap();
    let carol = ArmillaryHost::Caller::Principal {
        keyId: None,
        id: "carol".into(),
        access: access.clone(),
    };
    let nobody = ArmillaryHost::Caller::Principal {
        keyId: None, id: "nobody".into(),
        access: serde_json::from_value(json!({"scopes":[],
            "grants":{"models":{"kind":"ids","ids":[]},"recipes":{"kind":"ids","ids":[]},"workspaces":{"kind":"ids","ids":[]}}})).unwrap(),
    };
    let ask = || {
        serde_json::from_value::<ModelCallRequest>(
            json!({"messages":[{"role":"user","blocks":[{"kind":"text","text":"hi"}]}]}),
        )
        .unwrap()
    };
    assert!(host.models(&nobody, None).await.unwrap().items.is_empty());
    assert_eq!(
        host.model(&nobody, "pool").await.unwrap_err().code,
        "model.notFound"
    );
    assert_eq!(
        host.createModelCall(&nobody, "pool", "k", ask())
            .await
            .unwrap_err()
            .code,
        "auth.scopeMissing"
    );
    assert_eq!(
        host.createSession(
            &nobody,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                .unwrap()
        )
        .await
        .unwrap_err()
        .code,
        "recipe.notFound"
    );
    let session = host
        .createSession(
            &carol,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        host.sessions(&carol)
            .await
            .unwrap()
            .iter()
            .filter(|view| view.id == session.id)
            .count(),
        1
    );
    assert!(
        host.sessions(&nobody)
            .await
            .unwrap()
            .iter()
            .all(|view| view.id != session.id)
    );

    let run = host
        .startRun(
            &carol,
            &session.id,
            "first",
            serde_json::from_value(json!({"input":"hello"})).unwrap(),
        )
        .await
        .unwrap();
    wait(host, &session.id, &run.id, false).await;
    for code in [
        host.snapshot(&nobody, &session.id).await.unwrap_err().code,
        host.events(&nobody, &session.id, 0, 10)
            .await
            .unwrap_err()
            .code,
        host.startRun(
            &nobody,
            &session.id,
            "intruder",
            serde_json::from_value(json!({"input":"x"})).unwrap(),
        )
        .await
        .unwrap_err()
        .code,
        host.lifecycle(&nobody, &session.id, "close")
            .await
            .unwrap_err()
            .code,
        host.jobs(&nobody, &session.id, None)
            .await
            .unwrap_err()
            .code,
    ] {
        assert_eq!(code, "session.notFound");
    }
    assert_eq!(
        host.run(&nobody, &run.id).await.unwrap_err().code,
        "run.notFound"
    );
    assert_eq!(host.run(&carol, &run.id).await.unwrap().id, run.id);
    let first = host
        .createModelCall(&carol, "pool", "one", ask())
        .await
        .unwrap();
    assert_eq!(
        settled(host, "carol", &first.id).await.status,
        ModelCallStatus::Completed
    );

    let key = host
        .createKey(
            &ArmillaryHost::Caller::LocalOwner,
            "carol",
            serde_json::from_value(json!({"name":"narrow","access":access})).unwrap(),
        )
        .await
        .unwrap();
    let (admitted, _) = host.authenticate(&key.secret).await.unwrap();
    host.revokeKey(&ArmillaryHost::Caller::LocalOwner, "carol", &key.key.keyId)
        .await
        .unwrap();
    let before = fixture.evidence.calls.lock().await.len();
    let pending = host
        .createModelCall(&admitted, "pool", "revoked-key", ask())
        .await
        .unwrap();
    let failed = settled(host, "carol", &pending.id).await;
    assert_eq!(failed.status, ModelCallStatus::Failed);
    assert_eq!(failed.error.unwrap().code, "auth.scopeMissing");
    assert_eq!(fixture.evidence.calls.lock().await.len(), before);
    assert_eq!(
        host.createModelCall(&carol, "pool", "revoked-key", ask())
            .await
            .unwrap()
            .id,
        pending.id
    );
    host.setPrincipalStatus(
        &ArmillaryHost::Caller::LocalOwner,
        "carol",
        PrincipalStatus::Disabled,
    )
    .await
    .unwrap();
    let refused = host
        .createModelCall(&carol, "pool", "two", ask())
        .await
        .unwrap();
    let refused = settled(host, "carol", &refused.id).await;
    assert_eq!(refused.status, ModelCallStatus::Failed);
    assert_eq!(refused.error.unwrap().code, "auth.principalDisabled");

    host.setPrincipalStatus(
        &ArmillaryHost::Caller::LocalOwner,
        "carol",
        PrincipalStatus::Active,
    )
    .await
    .unwrap();
    let mut narrowed = access.clone();
    narrowed.grants.models = serde_json::from_value(json!({"kind":"ids","ids":[]})).unwrap();
    host.setPrincipalAccess(&ArmillaryHost::Caller::LocalOwner, "carol", narrowed)
        .await
        .unwrap();
    let revoked = host
        .createModelCall(&carol, "pool", "three", ask())
        .await
        .unwrap();
    let revoked = settled(host, "carol", &revoked.id).await;
    assert_eq!(revoked.status, ModelCallStatus::Failed);
    assert_eq!(revoked.error.unwrap().code, "auth.grantRevoked");
    fixture.host.stop().await;
}
