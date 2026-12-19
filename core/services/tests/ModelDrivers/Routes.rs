use super::*;
use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;

pub(super) async fn Publish(Host: &Host, Kind: &str, Value: Value) {
    Host.Store.PublishGatewayConfiguration(&serde_json::from_value(json!({"OperationId":Id(),"ExpectedRevision":Value["Revision"].as_u64().unwrap()-1,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap()).await.unwrap();
}
struct Fixture {
    _Dir: tempfile::TempDir,
    Host: Arc<Host>,
    Evidence: Arc<Evidence>,
    Session: String,
}
impl Fixture {
    async fn New(Native: bool) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Config: HostConfig = serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()},"ReadDescription":"Read text."})).unwrap();
        let Evidence = Arc::new(Evidence::default());
        let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
        if Native {
            *Evidence.Responses.lock().await = Some(Arc::new(
                ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
            ));
        }
        for (Id, Driver, Window) in [("a", "fixtureMain", 8192), ("b", "fixtureChild", 32768)] {
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":Id,"Revision":1,"Driver":Driver,"Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}})).await.unwrap();
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":Id,"Revision":1,"Instance":{"Id":Id},"ProviderModel":Id,"ContextTokens":Window,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{"future_setting":{"nested":[false,null,0]},"top_k":17},"Recipe":{"Version":"1","Profile":"Agent","Controls":{"topK":{"Kind":"Integer","Minimum":1,"Maximum":100,"Default":17,"Path":"/top_k"}}}})).await.unwrap();
            Publish(
                &Host,
                "InstancePolicies",
                json!({"Id":Id,"Revision":1,"Instance":{"Id":Id},"Enabled":true}),
            )
            .await;
        }
        Publish(&Host,"Policies",json!({"Id":"p","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":1000,"MaxQueued":16})).await;
        Publish(&Host,"Routes",json!({"Id":"pool","Revision":1,"Enabled":true,"Aliases":[],"Strategy":"RoundRobin","Policy":{"Id":"p"},"Requirements":{"Capabilities":["Chat"],"Profiles":["Agent"],"ContinuationFormats":[]},"Candidates":[{"Id":"a","Target":{"Kind":"Model","Reference":{"Id":"a"}},"Priority":0,"Weight":1},{"Id":"b","Target":{"Kind":"Model","Reference":{"Id":"b"}},"Priority":0,"Weight":1}]})).await;
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Prompts",
            0,
            json!({"Id":"Summary","Revision":1,"Content":"Summarize evidence.","Variables":[]}),
        )
        .await
        .unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes",0,json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"pool"},"Prompts":{"System":{"Mode":"None"},"Compact":{"Mode":"Reference","Reference":{"Id":"Summary"}}},"Compaction":{"KeepRecentRounds":0,"MaxSummaryTokens":128},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"TimeoutSeconds":30}})).await.unwrap();
        for Id in ["alice", "bob", "owner", "someoneElse"] {
            Host.CreatePrincipal(
                &ArmillaryServerCore::Caller::LocalOwner,
                serde_json::from_value(json!({"Id":Id,"Name":Id,"Access":{"Scopes":["Configuration:Read","Calls:Write","Sessions:Write"],
                    "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}}}))
                .unwrap(),
            )
            .await
            .unwrap();
        }
        let Session = Host
            .CreateSession(
                &ArmillaryServerCore::Caller::LocalOwner,
                serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                    .unwrap(),
            )
            .await
            .unwrap()
            .Id;
        Self {
            _Dir: Dir,
            Host,
            Evidence,
            Session,
        }
    }
    async fn Run(&self, Key: &str, Input: Value) -> RunView {
        let Run = self
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &self.Session,
                Key,
                serde_json::from_value(Input).unwrap(),
            )
            .await
            .unwrap();
        Wait(&self.Host, &self.Session, &Run.Id, false).await;
        Run
    }
    async fn Attempts(&self) -> Vec<GatewayAttempt> {
        self.Host
            .Store
            .GatewayUsage(
                &serde_json::from_value(
                    json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .Items
            .into_iter()
            .map(|Value| Value.Attempt)
            .collect()
    }
}

#[tokio::test]
async fn AnEnrolledModelRequiresAnEnabledChatRouteEvenForTheLocalOwner() {
    let Fixture = Fixture::New(false).await;
    let Host = &Fixture.Host;
    let mut Recipe = Host.Store.Config("Recipes", "r", 1).await.unwrap();
    Recipe["Id"] = json!("Unrouted");
    Recipe.as_object_mut().unwrap().remove("ModelRoute");
    Recipe["ModelBinding"] = json!({"Id":"a"});
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            0,
            Recipe.clone()
        )
        .await
        .unwrap_err()
        .Code,
        "Config.Invalid"
    );
    Recipe.as_object_mut().unwrap().remove("ModelBinding");
    Recipe["Id"] = json!("DisabledRoute");
    let Reference = VersionRef {
        Id: "pool".into(),
        Revision: 1,
    };
    let GatewayConfiguration::Routes(Existing) = Host
        .Store
        .GatewayConfiguration("Routes", &Reference)
        .await
        .unwrap()
    else {
        panic!()
    };
    let mut Disabled = json!(Existing.Value);
    Disabled["Enabled"] = json!(false);
    Disabled["Revision"] = json!(2);
    Publish(Host, "Routes", Disabled).await;
    Recipe["ModelRoute"] = json!({"Id":"pool"});
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            0,
            Recipe
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.RouteDisabled"
    );
    let mut Agent = json!({"Id":"Helper","Revision":1,"ModelBinding":{"Id":"a"},"Prompt":{"Mode":"None"},"Tools":[],"Delegates":[],"Budget":{"MaxTurns":1,"MaxOutputTokens":64,"MaxTokensPerTurn":64,"TimeoutSeconds":5}});
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Agents",
            0,
            Agent.clone()
        )
        .await
        .unwrap_err()
        .Code,
        "Config.Invalid"
    );
    Agent.as_object_mut().unwrap().remove("ModelBinding");
    Agent["ModelRoute"] = json!({"Id":"pool"});
    assert_eq!(
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Agents", 0, Agent)
            .await
            .unwrap_err()
            .Code,
        "Gateway.RouteDisabled"
    );
    assert!(Fixture.Evidence.Calls.lock().await.is_empty());
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn SessionRotatesOncePerTurnAndMetersTheExactNativeTarget() {
    let Fixture = Fixture::New(false).await;
    for Index in 0..2 {
        Fixture
            .Run(
                &format!("r{Index}"),
                json!({"Input":"hello","Controls":{"topK":23}}),
            )
            .await;
    }
    let Attempts = Fixture.Attempts().await;
    let Generated: Vec<_> = Attempts
        .iter()
        .filter(|Attempt| Attempt.Decision.Consumer == "Deferent.Generate")
        .collect();
    assert_eq!(Generated.len(), 2);
    assert_eq!(
        Generated
            .iter()
            .map(|Attempt| Attempt.Decision.SelectionOrdinal)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(
        Generated
            .iter()
            .map(|Attempt| Attempt.Decision.Target.Instance.Id.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    for Attempt in &Generated {
        let Selection = Fixture
            .Host
            .Store
            .ModelSelection(Attempt.Decision.SelectionId.as_deref().unwrap())
            .await
            .unwrap();
        let Group: Vec<_> = Attempts
            .iter()
            .filter(|Member| Member.Decision.SelectionId == Attempt.Decision.SelectionId)
            .collect();
        assert!(Group.len() >= 2);
        for Member in Group {
            assert_eq!(
                Member.Decision.Target,
                Selection.Choice.as_ref().unwrap().Target
            );
            assert_eq!(Member.Decision.SelectionOrdinal, Selection.Ordinal);
        }
    }
    let Calls = Fixture.Evidence.Calls.lock().await;
    for Call in Calls.iter().filter(|Call| Call["Kind"] == "infer") {
        assert_eq!(
            Call["Parameters"]["future_setting"]["nested"],
            json!([false, null, 0])
        );
        assert_eq!(Call["effective"]["top_k"], 23);
    }
    drop(Calls);
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn NativeExactContinuationKeepsItsOriginDespiteRoundRobinOrdinal() {
    let Fixture = Fixture::New(true).await;
    Fixture.Run("one", json!({"Input":"hello"})).await;
    Fixture.Run("two", json!({"Input":"Continue"})).await;
    let Attempts = Fixture.Attempts().await;
    let Generated: Vec<_> = Attempts
        .iter()
        .filter(|Attempt| Attempt.Decision.Consumer == "Deferent.Generate")
        .collect();
    assert_eq!(Generated.len(), 2);
    assert_eq!(Generated[1].Decision.SelectionOrdinal, 1);
    assert_eq!(Generated[1].Decision.Target.Instance.Id, "a");
    assert!(
        Generated[1]
            .Decision
            .Candidates
            .iter()
            .any(|Candidate| Candidate.CandidateId == "b"
                && Candidate.State == GatewayCandidateState::Rejected)
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ManualCompactionUsesItsSelectedWindowAndPersistsTheSelection() {
    let Fixture = Fixture::New(false).await;
    Fixture
        .Run("one", json!({"Input":"long evidence ".repeat(100)}))
        .await;
    let Run = Fixture
        .Run("Compact", json!({"Input":"/compact","Compaction":{}}))
        .await;
    let Snapshot = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Fixture.Session)
        .await
        .unwrap();
    let Checkpoint = &Snapshot["Compaction"];
    // Read the typed persisted checkpoint through its journal projection as well.
    let Attempts = Fixture.Attempts().await;
    let Summary = Attempts
        .iter()
        .find(|Attempt| Attempt.Decision.Consumer == "Deferent.Summarize")
        .unwrap();
    let Call = Fixture
        .Host
        .Store
        .GatewayCall(&Summary.CallId)
        .await
        .unwrap();
    assert!(
        matches!(Call.Spec.Intent.Owner,GatewayCallOwner::Run(ref Owner) if Owner.RunId==Run.Id)
    );
    assert_eq!(Summary.Decision.Target.Instance.Id, "b");
    assert_eq!(Summary.Decision.SelectionOrdinal, 1);
    assert_eq!(
        Checkpoint["ModelSelectionId"],
        json!(Summary.Decision.SelectionId)
    );
    assert_eq!(Checkpoint["Before"]["ConfiguredContextTokens"], 32768);
    assert_eq!(Checkpoint["After"]["Binding"]["Id"], "b");
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn NewInstancePolicyDoesNotRewriteFrozenSessionAndDisabledCandidateIsExcluded() {
    let Fixture = Fixture::New(false).await;
    Publish(
        &Fixture.Host,
        "InstancePolicies",
        json!({"Id":"a","Revision":2,"Instance":{"Id":"a"},"Enabled":false}),
    )
    .await;
    Fixture.Run("one", json!({"Input":"hello"})).await;
    let Snapshot = Fixture
        .Host
        .Store
        .SessionSnapshot(&Fixture.Session)
        .await
        .unwrap();
    assert_eq!(
        Snapshot.GatewayRoutes.unwrap()["a@1"]
            .Targets
            .iter()
            .find_map(|Target| match Target {
                GatewayFrozenTarget::Model(Target) if Target.Id == "a" =>
                    Some(Target.InstancePolicy.Revision),
                _ => None,
            }),
        Some(1)
    );
    let Attempts = Fixture.Attempts().await;
    assert!(
        Attempts
            .iter()
            .all(|Attempt| Attempt.Decision.Target.Instance.Id == "b")
    );
    assert!(Attempts.iter().all(|Attempt| {
        Attempt.Decision.Candidates.iter().any(|Candidate| {
            Candidate.CandidateId == "a" && Candidate.Reason == Some(GatewayRejection::Disabled)
        })
    }));
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn AutomaticSummaryReservesSelectedModelBudgetAndGenerationKeepsTheSameChoice() {
    let mut Fixture = Fixture::New(false).await;
    let mut Binding = Fixture.Host.Store.Config("Bindings", "b", 1).await.unwrap();
    Binding["Revision"] = json!(2);
    Binding["ContextTokens"] = json!(4096);
    Binding["MaxOutputTokens"] = json!(768);
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Bindings",
            1,
            Binding,
        )
        .await
        .unwrap();
    let GatewayConfiguration::Routes(RouteConfig) = Fixture
        .Host
        .Store
        .GatewayConfiguration(
            "Routes",
            &VersionRef {
                Id: "pool".into(),
                Revision: 1,
            },
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    let mut Route = json!(RouteConfig.Value);
    Route["Revision"] = json!(2);
    Publish(&Fixture.Host, "Routes", Route).await;
    let mut Recipe = Fixture.Host.Store.Config("Recipes", "r", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["Compaction"] = json!({"KeepRecentRounds":1,"MaxSummaryTokens":700,"Automatic":{"HeadroomTokens":1500,"MaxAttemptsPerRun":2,"MaxConsecutiveFailures":2}});
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap();
    Fixture.Session = Fixture
        .Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":2},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .Id;
    Fixture
        .Run(
            "one",
            json!({"Input":"Detailed original evidence. ".repeat(340)}),
        )
        .await;
    Fixture.Run("two", json!({"Input":"Continue"})).await;
    let Attempts = Fixture.Attempts().await;
    let Summary = Attempts
        .iter()
        .find(|Attempt| Attempt.Decision.Consumer == "Deferent.Summarize")
        .expect("automatic summary");
    let Generated = Attempts
        .iter()
        .find(|Attempt| {
            Attempt.Decision.Consumer == "Deferent.Generate"
                && Attempt.Decision.SelectionId == Summary.Decision.SelectionId
        })
        .unwrap();
    assert_eq!(Summary.Decision.Target, Generated.Decision.Target);
    assert_eq!(Summary.Decision.Target.Instance.Id, "b");
    let State = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Fixture.Session)
        .await
        .unwrap();
    assert_eq!(State["Compaction"]["Trigger"], "Automatic");
    assert_eq!(
        State["Compaction"]["Before"]["ConfiguredContextTokens"],
        4096
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn RecipeRoutesRejectDuplicateAndUnrelatedAnchorsBeforeSessionCreation() {
    let Fixture = Fixture::New(false).await;
    let Original = Fixture.Host.Store.Config("Recipes", "r", 1).await.unwrap();
    for (Revision, Duplicate) in [(2, true), (3, false)] {
        let mut Recipe = Original.clone();
        Recipe["Revision"] = json!(Revision);
        Recipe["ModelRoutes"] = json!([{"ModelBinding":{"Id":"b"},"Route":{"Id":"pool"}}]);
        if Duplicate {
            Recipe["ModelBindings"] = json!({"helper":{"Id":"b"}});
            let Copy = Recipe["ModelRoutes"][0].clone();
            Recipe["ModelRoutes"].as_array_mut().unwrap().push(Copy);
        } else {
            // Publication rejects a missing binding; the anchor exists but the route does not name it.
            let mut Unrelated = Fixture.Host.Store.Config("Bindings", "a", 1).await.unwrap();
            Unrelated["Id"] = json!("unrelated");
            Fixture
                .Host
                .PublishConfig(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    "Bindings",
                    0,
                    Unrelated,
                )
                .await
                .unwrap();
            Recipe["ModelRoutes"][0]["ModelBinding"]["Id"] = json!("unrelated");
        }
        Fixture
            .Host
            .PublishConfig(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Recipes",
                Revision - 1,
                Recipe,
            )
            .await
            .unwrap();
        assert_eq!(
            Fixture
                .Host
                .CreateSession(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    serde_json::from_value(
                        json!({"Recipe":{"Id":"r","Revision":Revision},"WorkspaceId":"w"})
                    )
                    .unwrap()
                )
                .await
                .unwrap_err()
                .Code,
            "Gateway.ModelRoute"
        );
    }
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn AuxiliaryRouteDoesNotInheritDeferentsCompactionWindowPolicy() {
    let Fixture = Fixture::New(false).await;
    let mut Recipe = Fixture.Host.Store.Config("Recipes", "r", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    crate::ModelRoutes::Single(&Fixture.Host.Store, "b", 1).await;
    Recipe["ModelRoute"] = json!({"Id":"b"});
    Recipe["ModelRoutes"] = json!([{"ModelBinding":{"Id":"a"},"Route":{"Id":"pool"}}]);
    Recipe["ModelBindings"] = json!({"helper":{"Id":"a"}});
    // Valid for the 32768-token main model; the auxiliary 8192-token candidate
    // never runs Deferent's automatic compaction and must not constrain it.
    Recipe["Compaction"] = json!({"KeepRecentRounds":1,"MaxSummaryTokens":128,"Automatic":{"HeadroomTokens":9000,"MaxAttemptsPerRun":2,"MaxConsecutiveFailures":2}});
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap();
    Fixture
        .Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":2},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    Fixture.Host.Stop().await;
}

impl Fixture {
    /// Publishes a copy of the fixture Recipe under `id` with `changes` applied.
    async fn Recipe(&self, Id: &str, Changes: Value) {
        let mut Recipe = self.Host.Store.Config("Recipes", "r", 1).await.unwrap();
        Recipe["Id"] = json!(Id);
        for (Key, Value) in Changes.as_object().unwrap() {
            Recipe[Key] = Value.clone();
        }
        self.Host
            .PublishConfig(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Recipes",
                0,
                Recipe,
            )
            .await
            .unwrap();
    }
    async fn Session(&self, Request: Value) -> ArmillaryServerPorts::Result<SessionView> {
        self.Host
            .CreateSession(
                &ArmillaryServerCore::Caller::LocalOwner,
                serde_json::from_value(Request).unwrap(),
            )
            .await
    }
    async fn EffectiveTopK(&self, Session: &str, Key: &str, Input: Value) -> Value {
        let Before = self.Evidence.Calls.lock().await.len();
        let Run = self
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                Session,
                Key,
                serde_json::from_value(Input).unwrap(),
            )
            .await
            .unwrap();
        Wait(&self.Host, Session, &Run.Id, false).await;
        let Calls = self.Evidence.Calls.lock().await;
        Calls[Before..]
            .iter()
            .find(|Call| Call["Kind"] == "infer" && Call["Summary"] == false)
            .unwrap()["effective"]["top_k"]
            .clone()
    }
}

#[tokio::test]
async fn ClientsChooseAnOfferedRouteAndItsControlsLayerUnderRunValues() {
    let Fixture = Fixture::New(false).await;
    Fixture
        .Recipe("chooser", json!({"ModelSelection":{"Routes":["pool"]}}))
        .await;
    crate::ModelRoutes::Single(&Fixture.Host.Store, "b", 1).await;
    for (Request, Code) in [
        (
            json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w","Model":"b"}),
            "Session.ModelNotSelectable",
        ),
        (
            json!({"Recipe":{"Id":"chooser","Revision":1},"WorkspaceId":"w","Model":"absent"}),
            "Session.ModelNotSelectable",
        ),
        (
            json!({"Recipe":{"Id":"chooser","Revision":1},"WorkspaceId":"w","Model":"pool","Controls":{"topK":500}}),
            "Controls.Invalid",
        ),
        (
            json!({"Recipe":{"Id":"chooser","Revision":1},"WorkspaceId":"w","Model":"pool","Controls":{"seed":1}}),
            "Controls.Unknown",
        ),
    ] {
        assert_eq!(Fixture.Session(Request).await.unwrap_err().Code, Code);
    }
    let View = Fixture
        .Session(json!({"Recipe":{"Id":"chooser","Revision":1},"WorkspaceId":"w","Model":"pool@1","Controls":{"topK":30}}))
        .await
        .unwrap();
    assert_eq!(json!(View.Model), json!({"Id":"pool","Revision":1}));
    assert_eq!(View.Lifetime, SessionLifetime::Persistent);
    assert_eq!(
        Fixture
            .EffectiveTopK(&View.Id, "First", json!({"Input":"hello"}))
            .await,
        30
    );
    assert_eq!(
        Fixture
            .EffectiveTopK(
                &View.Id,
                "Second",
                json!({"Input":"again","Controls":{"topK":40}})
            )
            .await,
        40
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn PinnedControlsWinAndAreClosedToClients() {
    let Fixture = Fixture::New(false).await;
    Fixture
        .Recipe(
            "pinned",
            json!({"ModelSelection":{"Routes":["pool"]},"PinnedControls":{"topK":5}}),
        )
        .await;
    let Refused = Fixture
        .Session(
            json!({"Recipe":{"Id":"pinned","Revision":1},"WorkspaceId":"w","Controls":{"topK":30}}),
        )
        .await
        .unwrap_err();
    assert_eq!(Refused.Code, "Controls.Unknown");
    let View = Fixture
        .Session(json!({"Recipe":{"Id":"pinned","Revision":1},"WorkspaceId":"w","Model":"pool"}))
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .EffectiveTopK(&View.Id, "First", json!({"Input":"hello"}))
            .await,
        5
    );
    let mut Invalid = Fixture.Host.Store.Config("Recipes", "r", 1).await.unwrap();
    Invalid["Id"] = json!("badPin");
    Invalid["PinnedControls"] = json!({"topK": 500});
    assert_eq!(
        Fixture
            .Host
            .PublishConfig(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Recipes",
                0,
                Invalid
            )
            .await
            .unwrap_err()
            .Code,
        "Controls.Invalid"
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ARecipeRunClosesItsSessionAndReplaysItsReceipt() {
    let Fixture = Fixture::New(false).await;
    Fixture
        .Recipe("chooser", json!({"ModelSelection":{"Routes":["pool"]}}))
        .await;
    let Request = || {
        serde_json::from_value::<RecipeRunRequest>(
            json!({"WorkspaceId":"w","Model":"pool","Controls":{"topK":12},"Run":{"Input":"hello"}}),
        )
        .unwrap()
    };
    let Catalog = Fixture
        .Host
        .Recipes(&Principal("owner"), None)
        .await
        .unwrap();
    let Chooser = Catalog
        .Items
        .iter()
        .find(|Item| Item.Recipe.Id == "chooser")
        .unwrap();
    assert_eq!(Chooser.SelectableModels, ["pool"]);
    assert_eq!(
        Fixture
            .Host
            .Recipe(&Principal("owner"), "chooser")
            .await
            .unwrap(),
        *Chooser
    );
    let First = Fixture
        .Host
        .RunRecipe(&Principal("owner"), "chooser", "Once", Request())
        .await
        .unwrap();
    Wait(&Fixture.Host, &First.SessionId, &First.Run.Id, false).await;
    let Deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let View = loop {
        let View = Fixture.Host.Store.Session(&First.SessionId).await.unwrap();
        if View.State == SessionState::Closed || std::time::Instant::now() > Deadline {
            break View;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(View.State, SessionState::Closed);
    assert_eq!(View.Lifetime, SessionLifetime::Run);
    assert_eq!(json!(View.Controls), json!({"topK":12}));
    let Replay = Fixture
        .Host
        .RunRecipe(&Principal("owner"), "chooser", "Once", Request())
        .await
        .unwrap();
    assert_eq!(Replay.SessionId, First.SessionId);
    assert_eq!(Replay.Run.Id, First.Run.Id);
    let Other = Fixture
        .Host
        .RunRecipe(&Principal("someoneElse"), "chooser", "Once", Request())
        .await
        .unwrap();
    assert_ne!(Other.SessionId, First.SessionId);
    Wait(&Fixture.Host, &Other.SessionId, &Other.Run.Id, false).await;
    let Calls = Fixture.Evidence.Calls.lock().await;
    assert!(
        Calls
            .iter()
            .filter(|Call| Call["Kind"] == "infer" && Call["Summary"] == false)
            .all(|Call| Call["effective"]["top_k"] == 12)
    );
    drop(Calls);
    Fixture.Host.Stop().await;
}

/// A principal holding every scope and grant.
fn Principal(Id: &str) -> ArmillaryServerCore::Caller {
    ArmillaryServerCore::Caller::Principal {
        KeyId: None, Id: Id.into(),
        Access: serde_json::from_value(json!({"Scopes":["Configuration:Read","Calls:Write","Sessions:Write"],
            "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}})).unwrap(),
    }
}

async fn Settled(Host: &Host, Principal: &str, Id: &str) -> ModelCall {
    let Deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let Call = Host
            .ModelCall(&self::Principal(Principal), Id)
            .await
            .unwrap();
        if !matches!(
            Call.Status,
            ModelCallStatus::Queued | ModelCallStatus::Running
        ) || std::time::Instant::now() > Deadline
        {
            return Call;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn AClientCallRunsOnAChosenCandidateWithItsControlsAndStaysWithItsPrincipal() {
    let Fixture = Fixture::New(false).await;
    let Host = &Fixture.Host;
    let Models = Host.Models(&Principal("alice"), None).await.unwrap();
    let Pool = Models
        .Items
        .iter()
        .find(|Model| Model.Model == "pool")
        .unwrap();
    assert_eq!(
        json!(Pool.Controls["topK"]),
        json!({"Kind":"Integer","Minimum":1.0,"Maximum":100.0,"Default":17})
    );
    assert_eq!(Pool.MaxOutputTokens, 512);
    let Request = |Text: &str, Controls: Value| {
        serde_json::from_value::<ModelCallRequest>(json!({
            "System": "Answer briefly.",
            "Messages": [{"Role":"User","Blocks":[{"Kind":"Text","Text":Text}]}],
            "Controls": Controls,
            "MaxOutputTokens": 64
        }))
        .unwrap()
    };
    for (Model, Body, Code) in [
        ("absent", Request("hello", json!({})), "Model.NotFound"),
        (
            "pool",
            Request("hello", json!({"topK": 500})),
            "Controls.Invalid",
        ),
        (
            "pool",
            Request("hello", json!({"seed": 1})),
            "Controls.Unknown",
        ),
    ] {
        assert_eq!(
            Host.CreateModelCall(&Principal("alice"), Model, "bad", Body)
                .await
                .unwrap_err()
                .Code,
            Code
        );
    }
    let Accepted = Host
        .CreateModelCall(
            &Principal("alice"),
            "pool",
            "First",
            Request("hello", json!({"topK": 9})),
        )
        .await
        .unwrap();
    assert_eq!(Accepted.Status, ModelCallStatus::Queued);
    assert_eq!(
        json!(Accepted.Model.Route),
        json!({"Id":"pool","Revision":1})
    );
    let Call = Settled(Host, "alice", &Accepted.Id).await;
    assert_eq!(Call.Status, ModelCallStatus::Completed, "{:?}", Call.Error);
    assert!(Call.Output.is_some());
    assert!(Call.Usage.is_some());
    let Replay = Host
        .CreateModelCall(
            &Principal("alice"),
            "pool",
            "First",
            Request("hello", json!({"topK": 9})),
        )
        .await
        .unwrap();
    assert_eq!(Replay.Id, Accepted.Id);
    assert_eq!(
        Host.CreateModelCall(
            &Principal("alice"),
            "pool",
            "First",
            Request("changed", json!({"topK": 9}))
        )
        .await
        .unwrap_err()
        .Code,
        "Idempotency.Conflict"
    );
    assert_eq!(
        Host.ModelCall(&Principal("bob"), &Accepted.Id)
            .await
            .unwrap_err()
            .Code,
        "Call.NotFound"
    );
    assert!(
        Host.ModelCalls(&Principal("bob"), None, 10)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    assert_eq!(
        Host.ModelCalls(&Principal("alice"), None, 10)
            .await
            .unwrap()
            .Items
            .len(),
        1
    );
    let Kinds: Vec<_> = Host
        .ModelCallEvents(&Principal("alice"), &Accepted.Id, 0)
        .await
        .unwrap()
        .into_iter()
        .map(|Event| Event.Kind)
        .collect();
    assert_eq!(Kinds, ["Call.Accepted", "Call.Accepted", "Call.Completed"]);
    assert!(
        Host.ModelCallDeltas(&Principal("alice"), &Accepted.Id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        Host.ModelCallDeltas(&Principal("bob"), &Accepted.Id)
            .await
            .unwrap_err()
            .Code,
        "Call.NotFound"
    );
    let Calls = Fixture.Evidence.Calls.lock().await;
    let Infer = Calls
        .iter()
        .find(|Call| Call["Kind"] == "infer" && Call["System"] == "Answer briefly.")
        .unwrap();
    assert_eq!(Infer["effective"]["top_k"], 9);
    drop(Calls);
    let Attempts = Fixture.Attempts().await;
    assert!(
        Attempts
            .iter()
            .any(|Attempt| Attempt.Decision.Consumer == "Client.Generate")
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn AContinuationKeepsItsCandidateAndReplaysTheConversation() {
    let Fixture = Fixture::New(false).await;
    let Host = &Fixture.Host;
    let Ask = |Text: &str, After: Option<&str>| {
        let mut Body = json!({"Messages":[{"Role":"User","Blocks":[{"Kind":"Text","Text":Text}]}]});
        if let Some(After) = After {
            Body["After"] = json!(After);
        }
        serde_json::from_value::<ModelCallRequest>(Body).unwrap()
    };
    let First = Host
        .CreateModelCall(
            &Principal("alice"),
            "pool",
            "one",
            Ask("first question", None),
        )
        .await
        .unwrap();
    assert_eq!(
        Settled(Host, "alice", &First.Id).await.Status,
        ModelCallStatus::Completed
    );
    // Round robin would move a fresh call to the other candidate.
    let Fresh = Host
        .CreateModelCall(&Principal("alice"), "pool", "fresh", Ask("unrelated", None))
        .await
        .unwrap();
    assert_ne!(Fresh.Model.Candidate, First.Model.Candidate);
    Settled(Host, "alice", &Fresh.Id).await;
    let Second = Host
        .CreateModelCall(
            &Principal("alice"),
            "pool",
            "two",
            Ask("second question", Some(&First.Id)),
        )
        .await
        .unwrap();
    assert_eq!(Second.Model.Candidate, First.Model.Candidate);
    assert_eq!(Second.After.as_deref(), Some(First.Id.as_str()));
    assert_eq!(
        Settled(Host, "alice", &Second.Id).await.Status,
        ModelCallStatus::Completed
    );
    let Calls = Fixture.Evidence.Calls.lock().await;
    let Replayed = Calls
        .iter()
        .rev()
        .find(|Call| Call["Kind"] == "infer" && Call["Summary"] == false)
        .unwrap();
    let Texts: Vec<_> = Replayed["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|Message| {
            (
                Message["Role"].as_str().unwrap().to_string(),
                Message["Blocks"][0]["Text"].clone(),
            )
        })
        .collect();
    assert_eq!(Texts.len(), 3);
    assert_eq!(Texts[0].1, "first question");
    assert_eq!(Texts[1].0, "Assistant");
    assert_eq!(Texts[2].1, "second question");
    drop(Calls);
    for (Principal, After, Code) in [
        ("bob", First.Id.as_str(), "Call.NotFound"),
        ("alice", "call_absent", "Call.NotFound"),
    ] {
        assert_eq!(
            Host.CreateModelCall(
                &self::Principal(Principal),
                "pool",
                "x",
                Ask("again", Some(After))
            )
            .await
            .unwrap_err()
            .Code,
            Code
        );
    }
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn APreviewCompilesEveryCandidateWithFieldSourcesAndNoCall() {
    let Fixture = Fixture::New(false).await;
    let Host = &Fixture.Host;
    let Body = serde_json::from_value::<ModelCallRequest>(json!({
        "Messages": [{"Role":"User","Blocks":[{"Kind":"Text","Text":"hello"}]}],
        "Controls": {"topK": 9},
        "MaxOutputTokens": 64
    }))
    .unwrap();
    let Preview = Host
        .PreviewModelCall(&Principal("alice"), "pool", Body.clone())
        .await
        .unwrap();
    assert_eq!(
        Preview
            .Candidates
            .iter()
            .map(|Candidate| Candidate.Candidate.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    for Candidate in &Preview.Candidates {
        assert!(Candidate.Conflicts.is_empty(), "{:?}", Candidate.Conflicts);
        let Request = Candidate.Request.as_ref().unwrap();
        assert_eq!(Request["top_k"], 9);
        assert_eq!(Request["max_tokens"], 64);
        let Source = |Path: &str| {
            Candidate
                .Fields
                .iter()
                .find(|Field| Field.Path == Path)
                .map(|Field| Field.Source.as_str())
        };
        assert_eq!(Source("/top_k"), Some("Control"));
        assert_eq!(Source("/future_setting/nested"), Some("Recipe"));
        assert_eq!(Source("/model"), Some("Runtime"));
        assert_eq!(Source("/max_tokens"), Some("Runtime"));
    }
    // A caller that may not read configuration sees no native request.
    let Reader = ArmillaryServerCore::Caller::Principal {
        KeyId: None, Id: "reader".into(),
        Access: serde_json::from_value(json!({"Scopes":["Models:Read"],
            "Grants":{"Models":{"Kind":"Ids","Ids":["pool"]},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}})).unwrap(),
    };
    let Hidden = Host
        .PreviewModelCall(&Reader, "pool", Body.clone())
        .await
        .unwrap();
    assert!(
        Hidden
            .Candidates
            .iter()
            .all(|Candidate| Candidate.Request.is_none())
    );
    assert!(
        Host.ModelCalls(&Principal("alice"), None, 10)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    assert!(Fixture.Attempts().await.is_empty());
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn GrantsBoundWhatACallerReachesAndEveryDispatchRechecksThePrincipal() {
    let Fixture = Fixture::New(false).await;
    let Host = &Fixture.Host;
    let Access: PrincipalAccess = serde_json::from_value(json!({"Scopes":["Models:Read","Calls:Write","Sessions:Write"],
        "Grants":{"Models":{"Kind":"Ids","Ids":["pool"]},"Recipes":{"Kind":"Ids","Ids":["r"]},"Workspaces":{"Kind":"Ids","Ids":["w"]}}})).unwrap();
    Host.CreatePrincipal(
        &ArmillaryServerCore::Caller::LocalOwner,
        serde_json::from_value(json!({"Id":"carol","Name":"Carol","Access":Access})).unwrap(),
    )
    .await
    .unwrap();
    let Carol = ArmillaryServerCore::Caller::Principal {
        KeyId: None,
        Id: "carol".into(),
        Access: Box::new(Access.clone()),
    };
    let Nobody = ArmillaryServerCore::Caller::Principal {
        KeyId: None, Id: "nobody".into(),
        Access: serde_json::from_value(json!({"Scopes":[],
            "Grants":{"Models":{"Kind":"Ids","Ids":[]},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}})).unwrap(),
    };
    let Ask = || {
        serde_json::from_value::<ModelCallRequest>(
            json!({"Messages":[{"Role":"User","Blocks":[{"Kind":"Text","Text":"hi"}]}]}),
        )
        .unwrap()
    };
    assert!(Host.Models(&Nobody, None).await.unwrap().Items.is_empty());
    assert_eq!(
        Host.Model(&Nobody, "pool").await.unwrap_err().Code,
        "Model.NotFound"
    );
    assert_eq!(
        Host.CreateModelCall(&Nobody, "pool", "k", Ask())
            .await
            .unwrap_err()
            .Code,
        "Auth.ScopeMissing"
    );
    assert_eq!(
        Host.CreateSession(
            &Nobody,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap()
        )
        .await
        .unwrap_err()
        .Code,
        "Recipe.NotFound"
    );
    let Session = Host
        .CreateSession(
            &Carol,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        Host.Sessions(&Carol)
            .await
            .unwrap()
            .iter()
            .filter(|View| View.Id == Session.Id)
            .count(),
        1
    );
    assert!(
        Host.Sessions(&Nobody)
            .await
            .unwrap()
            .iter()
            .all(|View| View.Id != Session.Id)
    );

    let Run = Host
        .StartRun(
            &Carol,
            &Session.Id,
            "First",
            serde_json::from_value(json!({"Input":"hello"})).unwrap(),
        )
        .await
        .unwrap();
    Wait(Host, &Session.Id, &Run.Id, false).await;
    for Code in [
        Host.Snapshot(&Nobody, &Session.Id).await.unwrap_err().Code,
        Host.Events(&Nobody, &Session.Id, 0, 10)
            .await
            .unwrap_err()
            .Code,
        Host.StartRun(
            &Nobody,
            &Session.Id,
            "intruder",
            serde_json::from_value(json!({"Input":"x"})).unwrap(),
        )
        .await
        .unwrap_err()
        .Code,
        Host.Lifecycle(&Nobody, &Session.Id, "close")
            .await
            .unwrap_err()
            .Code,
        Host.Jobs(&Nobody, &Session.Id, None)
            .await
            .unwrap_err()
            .Code,
    ] {
        assert_eq!(Code, "Session.NotFound");
    }
    assert_eq!(
        Host.Run(&Nobody, &Run.Id).await.unwrap_err().Code,
        "Run.NotFound"
    );
    assert_eq!(Host.Run(&Carol, &Run.Id).await.unwrap().Id, Run.Id);
    let First = Host
        .CreateModelCall(&Carol, "pool", "one", Ask())
        .await
        .unwrap();
    assert_eq!(
        Settled(Host, "carol", &First.Id).await.Status,
        ModelCallStatus::Completed
    );

    let Key = Host
        .CreateKey(
            &ArmillaryServerCore::Caller::LocalOwner,
            "carol",
            serde_json::from_value(json!({"Name":"narrow","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    let (Admitted, _) = Host.Authenticate(&Key.Secret).await.unwrap();
    Host.RevokeKey(
        &ArmillaryServerCore::Caller::LocalOwner,
        "carol",
        &Key.Key.KeyId,
    )
    .await
    .unwrap();
    let Before = Fixture.Evidence.Calls.lock().await.len();
    let Pending = Host
        .CreateModelCall(&Admitted, "pool", "revoked-key", Ask())
        .await
        .unwrap();
    let Failed = Settled(Host, "carol", &Pending.Id).await;
    assert_eq!(Failed.Status, ModelCallStatus::Failed);
    assert_eq!(Failed.Error.unwrap().Code, "Auth.ScopeMissing");
    assert_eq!(Fixture.Evidence.Calls.lock().await.len(), Before);
    assert_eq!(
        Host.CreateModelCall(&Carol, "pool", "revoked-key", Ask())
            .await
            .unwrap()
            .Id,
        Pending.Id
    );
    Host.SetPrincipalStatus(
        &ArmillaryServerCore::Caller::LocalOwner,
        "carol",
        PrincipalStatus::Disabled,
    )
    .await
    .unwrap();
    let Refused = Host
        .CreateModelCall(&Carol, "pool", "two", Ask())
        .await
        .unwrap();
    let Refused = Settled(Host, "carol", &Refused.Id).await;
    assert_eq!(Refused.Status, ModelCallStatus::Failed);
    assert_eq!(Refused.Error.unwrap().Code, "Auth.PrincipalDisabled");

    Host.SetPrincipalStatus(
        &ArmillaryServerCore::Caller::LocalOwner,
        "carol",
        PrincipalStatus::Active,
    )
    .await
    .unwrap();
    let mut Narrowed = Access.clone();
    Narrowed.Grants.Models = serde_json::from_value(json!({"Kind":"Ids","Ids":[]})).unwrap();
    Host.SetPrincipalAccess(&ArmillaryServerCore::Caller::LocalOwner, "carol", Narrowed)
        .await
        .unwrap();
    let Revoked = Host
        .CreateModelCall(&Carol, "pool", "three", Ask())
        .await
        .unwrap();
    let Revoked = Settled(Host, "carol", &Revoked.Id).await;
    assert_eq!(Revoked.Status, ModelCallStatus::Failed);
    assert_eq!(Revoked.Error.unwrap().Code, "Auth.GrantRevoked");
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn HostAssignsInstanceIds() {
    let Dir = tempfile::tempdir().unwrap();
    let Config: HostConfig = serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()},"ReadDescription":"Read text."})).unwrap();
    let Evidence = Arc::new(Evidence::default());
    let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Body = json!({"Revision":1,"DisplayName":"Platform","Driver":"fixtureMain","Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}});
    let First = Host
        .PublishConfig(&Owner, "Instances", 0, Body.clone())
        .await
        .unwrap();
    let Second = Host
        .PublishConfig(&Owner, "Instances", 0, Body)
        .await
        .unwrap();
    let Id = First["Id"].as_str().unwrap().to_owned();
    assert!(uuid::Uuid::parse_str(&Id).is_ok(), "{Id}");
    assert_eq!(Id, Id.to_lowercase());
    assert_ne!(Second["Id"], First["Id"]);
    assert_eq!(
        Host.Config("Instances", &Id, 1).await.unwrap()["DisplayName"],
        "Platform"
    );
    // The name changes in a new revision; the ID stays.
    let mut Renamed = First.clone();
    Renamed["Revision"] = json!(2);
    Renamed["DisplayName"] = json!("Johor");
    assert_eq!(
        Host.PublishConfig(&Owner, "Instances", 1, Renamed)
            .await
            .unwrap()["Id"],
        Id
    );
    // The assigned ID is referable.
    Host.PublishConfig(&Owner, "Bindings", 0, json!({"Id":"m","Revision":1,"Instance":{"Id":Id},"ProviderModel":"m","ContextTokens":8192,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
    // A supplied ID is kept, and a later revision without an ID is refused.
    let Supplied = Host.PublishConfig(&Owner, "Instances", 0, json!({"Id":"vLLM@Local","Revision":1,"Driver":"fixtureMain","Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}})).await.unwrap();
    assert_eq!(Supplied["Id"], "vLLM@Local");
    assert!(Host.PublishConfig(&Owner, "Instances", 1, json!({"Revision":2,"Driver":"fixtureMain","Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}})).await.is_err());
}

#[tokio::test]
async fn PublicationRefusesAReferenceThatNamesARevision() {
    let Fixture = Fixture::New(false).await;
    let Host = &Fixture.Host;
    let mut Recipe = Host.Store.Config("Recipes", "r", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["Prompts"]["Compact"]["Reference"] = json!({"Id":"Summary","Revision":1});
    let Fault = Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap_err();
    assert_eq!(Fault.Code, "Config.Invalid");
    assert_eq!(Fault.Params["Path"], "/Prompts/Compact/Reference");
    let mut Binding = Host.Store.Config("Bindings", "a", 1).await.unwrap();
    Binding["Revision"] = json!(2);
    Binding["Instance"] = json!({"Id":"a","Revision":1});
    let Fault = Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Bindings",
            1,
            Binding,
        )
        .await
        .unwrap_err();
    assert_eq!(Fault.Code, "Config.Invalid");
    assert_eq!(Fault.Params["Path"], "/Instance");
    assert_eq!(Fault.Params["Kind"], "Instances");
}

#[tokio::test]
async fn ARunOfAnEarlierSessionUsesTheRevisionsItRecorded() {
    let Fixture = Fixture::New(false).await;
    let Host = &Fixture.Host;
    // Both models gain a revision after the Session froze revision 1.
    for Id in ["a", "b"] {
        for Kind in ["Instances", "Bindings"] {
            let mut Body = Host.Store.Config(Kind, Id, 1).await.unwrap();
            Body["Revision"] = json!(2);
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 1, Body)
                .await
                .unwrap();
        }
    }
    let Old = Fixture.Run("old", json!({"Input":"hello"})).await;
    let Later = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .Id;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Later,
            "new",
            serde_json::from_value(json!({"Input":"hello"})).unwrap(),
        )
        .await
        .unwrap();
    Wait(Host, &Later, &Run.Id, false).await;
    // Each decision names the exact revisions of its target and instance:
    // the earlier Session's recorded ones, then the later Session's.
    let Revisions: Vec<_> = Fixture
        .Attempts()
        .await
        .iter()
        .filter(|Attempt| Attempt.Decision.Consumer == "Deferent.Generate")
        .map(|Attempt| {
            let GatewayTargetVersion::Model(Target) = &Attempt.Decision.Target.Target else {
                panic!("expected a model target")
            };
            (
                Target.Reference.Revision,
                Attempt.Decision.Target.Instance.Revision,
            )
        })
        .collect();
    assert_eq!(Revisions, [(1, 1), (2, 2)]);
    let Snapshot = Host
        .RunSnapshot(&ArmillaryServerCore::Caller::LocalOwner, &Old.Id)
        .await
        .unwrap();
    let Recorded = Snapshot.ConfigurationRevisions.unwrap();
    assert_eq!(Recorded["Bindings"]["a"], 1);
    assert_eq!(Recorded["Instances"]["b"], 1);
}

#[path = "Routes/ModelChange.rs"]
mod ModelChange;

#[path = "Routes/PriceBook.rs"]
mod PriceBook;
