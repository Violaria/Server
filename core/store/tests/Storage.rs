use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    ApprovalJournal, EventSink, RunJournal, ToolJournal, TranscriptJournal,
};
use ArmillaryStore::Store;
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

#[tokio::test]
async fn WalInitializationRemainsPersistentWithoutReconfiguringPoolConnections() {
    use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Options = SqliteConnectOptions::new().filename(Dir.path().join("armillarium.sqlite3"));
    let mut Writer = SqliteConnection::connect_with(&Options).await.unwrap();
    let Mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&mut Writer)
        .await
        .unwrap();
    assert_eq!(Mode, "wal");
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut Writer)
        .await
        .unwrap();
    let Reopened = tokio::time::timeout(Duration::from_secs(2), Store::Open(Dir.path()))
        .await
        .unwrap()
        .unwrap();
    assert!(Reopened.Ready().await);
    sqlx::query("ROLLBACK").execute(&mut Writer).await.unwrap();
    Reopened.Close().await;
    Writer.close().await.unwrap();
    Store.Close().await;
}

async fn Seed(Store: &Store) -> SessionSnapshot {
    for (Kind, Value) in [
        (
            "Instances",
            json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":2,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Prompts",
            json!({"Id":"main","Revision":1,"Content":"Workspace {{workspaceId}}.","Variables":["workspaceId"]}),
        ),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"Reference","Reference":{"Id":"main"}}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            ModelRoutes::Single(Store, "brain", 1).await;
        }
        Store.PublishConfig(Kind, 0, Value).await.unwrap();
    }
    Store
        .Resolve(
            &VersionRef {
                Id: "Agent".into(),
                Revision: 1,
            },
            &BTreeMap::from([("workspaceId".into(), "a".into())]),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn CompletedResultSurvivesBeforeOrderedMessagesAndSiblingCompletion() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "k",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "batch".into(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    let Calls: Vec<_> = ["slow", "fast"]
        .into_iter()
        .map(|Id| ToolCall {
            Id: Id.into(),
            Name: "Read".into(),
            Arguments: json!({}),
        })
        .collect();
    Journal
        .AppendMessage(&Message {
            Native: None,
            Skill: None,
            Source: None,
            Id: "Assistant".into(),
            Role: "Assistant".into(),
            Blocks: Calls
                .iter()
                .map(|Call| ContentBlock {
                    Kind: "ToolCall".into(),
                    Text: None,
                    ToolCall: Some(Call.clone()),
                    ToolResult: None,
                    Artifact: None,
                    NativeTool: None,
                })
                .collect(),
        })
        .await
        .unwrap();
    for Call in &Calls {
        Journal
            .BeginCall(
                Call,
                &SideEffect::None,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
            )
            .await
            .unwrap();
    }
    let Fast = ToolResult {
        Skill: None,
        CallId: "fast".into(),
        Name: "Read".into(),
        Content: json!({"Text":"saved-before-crash"}),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
    };
    Journal.RecordCallResult(&Fast).await.unwrap();
    Journal.RecordCallResult(&Fast).await.unwrap();
    let mut Conflict = Fast.clone();
    Conflict.Content = json!({"Text":"different"});
    assert_eq!(
        Journal.RecordCallResult(&Conflict).await.unwrap_err().Code,
        "Tool.ResultConflict"
    );
    assert!(
        !Store.Snapshot("s").await.unwrap()["Messages"]
            .to_string()
            .contains("saved-before-crash")
    );
    // Simulate loss of the running batch, with only the second result persisted.
    Store.Recover().await.unwrap();
    let Messages = Journal.Messages().await.unwrap();
    let Results: Vec<_> = Messages
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| Block.ToolResult.as_ref())
        .collect();
    assert_eq!(
        Results
            .iter()
            .map(|Result| Result.CallId.as_str())
            .collect::<Vec<_>>(),
        vec!["slow", "fast"]
    );
    assert!(Results[0].IsError);
    assert_eq!(Results[1], &Fast);
    let Events = Store.Events("s", 0, 256).await.unwrap();
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Tool.Result" && Event.CallId.as_deref() == Some("fast"))
            .count(),
        1
    );
}
#[tokio::test]
async fn ImmutableConfigurationPromptAbsenceAndMissingRevisions() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    assert_eq!(Snapshot.Prompts["System"].Content, "Workspace a.");
    let mut Recipe = serde_json::to_value(&Snapshot.Recipe).unwrap();
    assert_eq!(
        Store
            .PublishConfig("Recipes", 0, Recipe.clone())
            .await
            .unwrap_err()
            .Code,
        "Config.RevisionConflict"
    );
    Recipe["Revision"] = json!(2);
    Recipe["Prompts"] = json!({});
    Store
        .PublishConfig("Recipes", 1, Recipe.clone())
        .await
        .unwrap();
    assert_eq!(
        Store
            .Resolve(
                &VersionRef {
                    Id: "Agent".into(),
                    Revision: 2
                },
                &BTreeMap::new()
            )
            .await
            .unwrap_err()
            .Code,
        "Prompt.Required"
    );
    Recipe["Revision"] = json!(3);
    Recipe["Prompts"] = json!({"System":{"Mode":"None"}});
    Store.PublishConfig("Recipes", 2, Recipe).await.unwrap();
    assert!(
        Store
            .Resolve(
                &VersionRef {
                    Id: "Agent".into(),
                    Revision: 3
                },
                &BTreeMap::new()
            )
            .await
            .unwrap()
            .Prompts
            .is_empty()
    );
    let mut Prompt = Store.Config("Prompts", "main", 1).await.unwrap();
    Prompt["Revision"] = json!(2);
    Prompt["Content"] = json!("Changed");
    Store.PublishConfig("Prompts", 1, Prompt).await.unwrap();
    assert_eq!(Snapshot.Prompts["System"].Content, "Workspace a.");
    assert_eq!(
        Store.Config("Prompts", "main", 99).await.unwrap_err().Code,
        "Config.Missing"
    );
}
#[tokio::test]
async fn AcceptanceEventsCursorAndRecoveryAreDurable() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Request = RunRequest {
        TimeZone: None,
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Skill: None,
        Workflow: None,
        Input: "hello".into(),
        AttemptOf: None,
        Driven: None,
        Attachments: None,
    };
    let (Run, true) = Store.AcceptRun("s", "Key", &Request).await.unwrap() else {
        panic!("new acceptance")
    };
    let (Same, false) = Store.AcceptRun("s", "Key", &Request).await.unwrap() else {
        panic!("Retry")
    };
    assert_eq!(Run.Id, Same.Id);
    assert_eq!(
        Store
            .AcceptRun(
                "s",
                "Key",
                &RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "different".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Idempotency.Conflict"
    );
    assert_eq!(
        Store
            .AcceptRun("s", "other", &Request)
            .await
            .unwrap_err()
            .Code,
        "Run.Active"
    );
    let Journal = Store.Journal("s", &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    Journal
        .Emit("Model.Text", json!({"Text":"Partial"}))
        .await
        .unwrap();
    let Cursor = Store.Session("s").await.unwrap().Cursor.parse().unwrap();
    Store.Close().await;
    drop(Journal);
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Recovered = Store.Recover().await.unwrap();
    assert_eq!(Recovered[0].State, RunState::Interrupted);
    let Events = Store.Events("s", 0, 256).await.unwrap();
    for (Index, Event) in Events.iter().enumerate() {
        assert_eq!(Event.Sequence, (Index + 1).to_string());
    }
    assert_eq!(Store.Events("s", Cursor, 256).await.unwrap().len(), 1);
    let View = Store.Snapshot("s").await.unwrap();
    assert_eq!(View["Cursor"], Events.last().unwrap().Sequence);
    Store.PruneEvents("s", Cursor).await.unwrap();
    assert_eq!(
        Store.Events("s", 0, 10).await.unwrap_err().Code,
        "Events.ResetRequired"
    );
    assert!(Store.Events("s", Cursor, 10).await.is_ok());
}
#[tokio::test]
async fn UnknownEffectIsNotRepeatedAndSuccessfulResultIsReusable() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "k",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "write".into(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    let Read = ToolCall {
        Id: "r".into(),
        Name: "Read".into(),
        Arguments: json!({"Path":"x"}),
    };
    assert!(
        Journal
            .BeginCall(
                &Read,
                &SideEffect::None,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Read.Name)
            )
            .await
            .unwrap()
            .is_none()
    );
    let Result = ToolResult {
        Skill: None,
        CallId: "r".into(),
        Name: "Read".into(),
        Content: json!({"Text":"saved"}),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
    };
    Journal.FinishCall(&Result).await.unwrap();
    assert_eq!(
        Journal
            .BeginCall(
                &Read,
                &SideEffect::None,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Read.Name)
            )
            .await
            .unwrap(),
        Some(Result)
    );
    let Write = ToolCall {
        Id: "w".into(),
        Name: "Fixture.Write".into(),
        Arguments: json!({}),
    };
    Journal
        .BeginCall(
            &Write,
            &SideEffect::Reconcile,
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Write.Name),
        )
        .await
        .unwrap();
    // External effect happens, then the process dies before storing its result.
    std::fs::write(Dir.path().join("external-effect"), "Once").unwrap();
    let Recovered = Store.Recover().await.unwrap();
    assert_eq!(Recovered[0].State, RunState::ReconcileRequired);
    assert_eq!(
        Journal
            .BeginCall(
                &Write,
                &SideEffect::Reconcile,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Write.Name)
            )
            .await
            .unwrap_err()
            .Code,
        "Tool.PendingEffect"
    );
    Store.ResolveRun(&Run.Id, "Unknown", None).await.unwrap();
    let Receipt = Store.RunEffect(&Run.Id, "w").await.unwrap();
    assert!(Receipt.Result.unwrap().IsError);
    assert_eq!(Receipt.Attempts.len(), 1);
    assert_eq!(Receipt.Attempts[0].State, EffectAttemptState::Uncertain);
    assert_eq!(
        std::fs::read_to_string(Dir.path().join("external-effect")).unwrap(),
        "Once"
    );
}
#[tokio::test]
async fn ArtifactsBackupCorruptionOwnershipAndNewSchema() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Artifact = Store
        .PublishArtifact("s", b"known bytes", "text/plain", json!({}))
        .await
        .unwrap();
    assert_eq!(
        Store
            .Artifact("wrong", &Artifact.Id)
            .await
            .unwrap_err()
            .Code,
        "Artifact.NotFound"
    );
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    let RestorePath = Dir.path().join("restored");
    Store::Restore(&Backup, &RestorePath).await.unwrap();
    assert_eq!(
        Store::Restore(&Backup, &RestorePath)
            .await
            .unwrap_err()
            .Code,
        "Backup.Exists"
    );
    let Restored = Store::Open(&RestorePath).await.unwrap();
    assert_eq!(
        Restored.Artifact("s", &Artifact.Id).await.unwrap().1,
        b"known bytes"
    );
    assert!(Restored.Recover().await.unwrap().is_empty());
    Restored.Close().await;
    std::fs::write(Backup.join("artifacts").join(&Artifact.Sha256), "Broken").unwrap();
    let CorruptRestore = Dir.path().join("corrupt-restore");
    assert_eq!(
        Store::Restore(&Backup, &CorruptRestore)
            .await
            .unwrap_err()
            .Code,
        "Artifact.Corrupt"
    );
    assert!(!CorruptRestore.exists());
    std::fs::write(Backup.join("armillarium.sqlite3"), "broken database").unwrap();
    assert_eq!(
        Store::Restore(&Backup, &CorruptRestore)
            .await
            .unwrap_err()
            .Code,
        "Backup.Corrupt"
    );
    std::fs::write(
        Dir.path().join("artifacts").join(&Artifact.Sha256),
        "corrupted",
    )
    .unwrap();
    assert_eq!(
        Store.Artifact("s", &Artifact.Id).await.unwrap_err().Code,
        "Artifact.Corrupt"
    );
    std::fs::write(Dir.path().join("staging/orphan"), "orphan").unwrap();
    assert_eq!(Store.CollectOrphans(Duration::ZERO).await.unwrap(), 1);
    Store.Close().await;
    let Pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        Dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    sqlx::query("PRAGMA user_version=999")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    match Store::Open(Dir.path()).await {
        Err(Error) => assert_eq!(Error.Code, "Storage.Incompatible"),
        Ok(_) => panic!("new schema accepted"),
    }
    let _: Value = json!({});
}

#[tokio::test]
async fn ProcessCrashPreservesAcceptanceEventsAndRequiresEffectReconciliation() {
    const Env: &str = "ARMILLARIUM_CRASH_TEST_DIRECTORY";
    if let Some(Path) = std::env::var_os(Env) {
        let Path = std::path::PathBuf::from(Path);
        let Store = Store::Open(&Path).await.unwrap();
        let Snapshot = Seed(&Store).await;
        Store
            .CreateSession(
                "crashed",
                "a",
                &Snapshot,
                &ArmillaryStore::SessionTerms::Persistent(),
            )
            .await
            .unwrap();
        let (Run, _) = Store
            .AcceptRun(
                "crashed",
                "lost-response",
                &RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "write".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap();
        let Journal = Store.Journal("crashed", &Run.Id);
        Journal.Transition(RunState::Running, None).await.unwrap();
        Journal
            .BeginCall(
                &ToolCall {
                    Id: "Effect".into(),
                    Name: "Fixture.Write".into(),
                    Arguments: json!({}),
                },
                &SideEffect::Reconcile,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain("Tool"),
            )
            .await
            .unwrap();
        std::fs::write(Path.join("external-effect"), "exactly once").unwrap();
        // Abrupt process termination: no Drop handlers, HTTP response or SSE publication.
        std::process::exit(73);
    }
    let Directory = tempfile::tempdir().unwrap();
    let Status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ProcessCrashPreservesAcceptanceEventsAndRequiresEffectReconciliation",
            "--nocapture",
        ])
        .env(Env, Directory.path())
        .status()
        .unwrap();
    assert_eq!(Status.code(), Some(73));
    let Store = Store::Open(Directory.path()).await.unwrap();
    let Recovered = Store.Recover().await.unwrap();
    assert_eq!(Recovered.len(), 1);
    let Run = &Recovered[0];
    assert_eq!(Run.State, RunState::ReconcileRequired);
    let (Same, Accepted) = Store
        .AcceptRun(
            "crashed",
            "lost-response",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "write".into(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    assert!(!Accepted);
    assert_eq!(Same.Id, Run.Id);
    let Receipt = Store.RunEffect(&Same.Id, "Effect").await.unwrap();
    assert_eq!(Receipt.Attempts.len(), 1);
    assert_eq!(Receipt.Attempts[0].RunId, Run.Id);
    assert_eq!(Receipt.Attempts[0].State, EffectAttemptState::Uncertain);
    assert!(Receipt.Result.is_none());
    assert_eq!(Receipt, Store.RunEffect(&Run.Id, "Effect").await.unwrap());
    let Events = Store.Events("crashed", 0, 128).await.unwrap();
    for (Index, Event) in Events.iter().enumerate() {
        assert_eq!(Event.Sequence, (Index + 1).to_string());
    }
    let Result = ToolResult {
        Skill: None,
        CallId: "Effect".into(),
        Name: "Fixture.Write".into(),
        Content: json!({"verified":"exactly once"}),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
    };
    assert_eq!(
        Store
            .Reconcile(&Run.Id, &Result, "")
            .await
            .unwrap_err()
            .Code,
        "Run.ReconcileNote"
    );
    assert_eq!(
        Store
            .Reconcile(
                &Run.Id,
                &Result,
                "Verified external file after process failure"
            )
            .await
            .unwrap()
            .State,
        RunState::Interrupted
    );
    assert!(
        Store
            .AcceptRun(
                "crashed",
                "implicit-retry",
                &RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "Continue".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                }
            )
            .await
            .is_err()
    );
    assert!(
        Store
            .AcceptRun(
                "crashed",
                "explicit-attempt",
                &RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "Continue".into(),
                    AttemptOf: Some(Run.Id.clone()),
                    Driven: None,
                    Attachments: None,
                }
            )
            .await
            .unwrap()
            .1
    );
    assert_eq!(
        std::fs::read_to_string(Directory.path().join("external-effect")).unwrap(),
        "exactly once"
    );
}

struct BatchModel;
#[async_trait::async_trait]
impl ArmillaryServerPorts::LanguageModel for BatchModel {
    async fn Generate(
        &self,
        _: &ArmillaryServerPorts::SessionContext,
        _: &[Message],
        _: &[ToolDefinition],
        _: u64,
        _: &dyn EventSink,
    ) -> ArmillaryServerPorts::Result<ArmillaryServerPorts::ModelOutput> {
        Ok(ArmillaryServerPorts::ModelOutput {
            Message: Message {
                Native: None,
                Skill: None,
                Source: None,
                Id: "batch".into(),
                Role: "Assistant".into(),
                Blocks: ["slow", "fast"]
                    .map(|Id| ContentBlock {
                        Kind: "ToolCall".into(),
                        Text: None,
                        ToolCall: Some(ToolCall {
                            Id: Id.into(),
                            Name: "Read".into(),
                            Arguments: json!({}),
                        }),
                        ToolResult: None,
                        Artifact: None,
                        NativeTool: None,
                    })
                    .into(),
            },
            OutputTokens: 1,
        })
    }
}
struct DelayedTools;
#[async_trait::async_trait]
impl ArmillaryServerPorts::ToolHost for DelayedTools {
    fn Describe(&self) -> Vec<ToolDefinition> {
        vec![]
    }
    fn Validate(&self, _: &ToolCall) -> ArmillaryServerPorts::Result<ToolDefinition> {
        Ok(serde_json::from_value(json!({"Name":"Read","Attributes":ArmillaryServerPorts::ToolAttributePolicy::Plain("Read"),"Description":"Read fixture","InputSchema":{"type":"object"},"OutputSchema":{},"SideEffect":"None","ImplementationDigest":"Fixture"})).unwrap())
    }
    async fn Invoke(
        &self,
        _: &ArmillaryServerPorts::SessionContext,
        Call: &ToolCall,
        _: &dyn EventSink,
    ) -> ArmillaryServerPorts::Result<ToolResult> {
        if Call.Id == "slow" {
            std::future::pending::<()>().await;
        }
        Ok(ToolResult {
            Skill: None,
            CallId: Call.Id.clone(),
            Name: Call.Name.clone(),
            Content: json!({"Text":"fast-result"}),
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
        })
    }
}
#[tokio::test]
async fn RuntimeSavesFastResultWhileSiblingIsPendingAndRecoveryKeepsOrder() {
    use ArmillaryServerPorts::{Control, Runtime, SessionContext};
    use std::sync::Arc;
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let mut Snapshot = Seed(&Store).await;
    Snapshot.ToolDefinitions = vec![
        ArmillaryServerPorts::ToolHost::Validate(
            &DelayedTools,
            &ToolCall {
                Id: "pin".into(),
                Name: "Read".into(),
                Arguments: json!({}),
            },
        )
        .unwrap(),
    ];
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "batch",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "batch".into(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: Run.Id.clone(),
        WorkspaceId: "a".into(),
        Snapshot,
        Control: Arc::new(Control::default()),
    };
    let Task = tokio::spawn(async move {
        ArmillaryServerOrchestration::Execution(&Runtime {
            Model: Arc::new(BatchModel),
            Tools: Arc::new(DelayedTools),
            Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
        })
        .Run(Context, Journal)
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if Store
                .Events("s", 0, 256)
                .await
                .unwrap()
                .iter()
                .any(|Event| Event.Type == "Tool.Result" && Event.Payload["CallId"] == "fast")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!Task.is_finished());
    assert!(
        Store
            .Journal("s", &Run.Id)
            .Messages()
            .await
            .unwrap()
            .iter()
            .all(|Message| Message.Role != "Tool")
    );
    Task.abort();
    let _ = Task.await;
    Store.Recover().await.unwrap();
    let Messages = Store.Journal("s", &Run.Id).Messages().await.unwrap();
    let Results: Vec<_> = Messages
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| Block.ToolResult.as_ref())
        .collect();
    assert_eq!(Results.len(), 2);
    assert_eq!(Results[0].CallId, "slow");
    assert!(Results[0].IsError);
    assert_eq!(Results[1].CallId, "fast");
    assert_eq!(Results[1].Content, json!({"Text":"fast-result"}));
}

#[tokio::test]
async fn ContextObservationSurvivesReopenAndIsSessionScoped() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Config = Seed(&Store).await;
    for Session in ["metered", "untouched"] {
        Store
            .CreateSession(
                Session,
                "a",
                &Config,
                &ArmillaryStore::SessionTerms::Persistent(),
            )
            .await
            .unwrap();
    }
    let (Run, _) = Store
        .AcceptRun(
            "metered",
            "m",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "中文".into(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Before = Store.Snapshot("metered").await.unwrap();
    let Measurement = ArmillaryServerPorts::Context::Measurement(
        &Config.Binding,
        "VllmRender",
        123,
        Some(1000),
        40,
    )
    .unwrap();
    let Composition = json!({"RequestId": Measurement.RequestId, "SystemBytes": 3,
        "MessageBytes": 6, "ToolExchangeBytes": 9, "ToolDefinitionBytes": 12});
    let Journal = Store.Journal("metered", &Run.Id);
    Journal
        .Emit(
            ArmillaryServerPorts::Context::InputCompositionEvent,
            Composition.clone(),
        )
        .await
        .unwrap();
    Journal
        .Emit("Extension.Context.Measured", json!(Measurement))
        .await
        .unwrap();
    assert!(
        Store
            .Snapshot("untouched")
            .await
            .unwrap()
            .get("ContextMeasurement")
            .is_none()
    );
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    let After = Store.Snapshot("metered").await.unwrap();
    assert_eq!(After["Messages"], Before["Messages"]);
    assert_eq!(After["ContextMeasurement"], json!(Measurement));
    assert_eq!(After["ContextInputComposition"], Composition);
    assert_eq!(
        After["Cursor"].as_str().unwrap().parse::<u64>().unwrap(),
        Before["Cursor"].as_str().unwrap().parse::<u64>().unwrap() + 2
    );
    let Other =
        ArmillaryServerPorts::Context::Measurement(&Config.Binding, "VllmRender", 50, None, 10)
            .unwrap();
    Store
        .Journal("metered", &Run.Id)
        .Emit("Extension.Context.Measured", json!(Other))
        .await
        .unwrap();
    let Latest = Store.Snapshot("metered").await.unwrap();
    assert_eq!(Latest["ContextMeasurement"], json!(Other));
    assert!(Latest.get("ContextInputComposition").is_none());
}

fn Input(Text: &str) -> RunRequest {
    RunRequest {
        TimeZone: None,
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Skill: None,
        Workflow: None,
        Input: Text.into(),
        AttemptOf: None,
        Driven: None,
        Attachments: None,
    }
}
async fn Connect(Dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(Dir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn FinishedRunRejectsLateTransitionsAndAnExpiredApprovalIsACancellation() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store.AcceptRun("s", "k", &Input("Ask")).await.unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let Waiting = tokio::spawn({
        let Journal = Journal.clone();
        async move {
            Journal
                .Approval(
                    &ToolCall {
                        Id: "Call".into(),
                        Name: "Fixture.Write".into(),
                        Arguments: json!({}),
                    },
                    None,
                    &ArmillaryServerPorts::ToolAttributePolicy::Plain("Tool"),
                    None,
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while Store.Run(&Run.Id).await.unwrap().State != RunState::AwaitingPermission {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    // Another owner finishes the Run while its approval is still undecided.
    Store
        .Journal("s", &Run.Id)
        .Transition(RunState::Cancelled, None)
        .await
        .unwrap();
    let Outcome = tokio::time::timeout(Duration::from_secs(3), Waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Outcome.unwrap_err().Code, "Run.Cancelled");
    assert_eq!(Store.Run(&Run.Id).await.unwrap().State, RunState::Cancelled);
    for Late in [
        RunState::Running,
        RunState::Completed,
        RunState::Interrupted,
        RunState::Queued,
    ] {
        assert_eq!(
            Journal.Transition(Late, None).await.unwrap_err().Code,
            "Run.InvalidTransition"
        );
    }
    assert_eq!(Store.Run(&Run.Id).await.unwrap().State, RunState::Cancelled);
    let States: Vec<_> = Store
        .Events("s", 0, 256)
        .await
        .unwrap()
        .into_iter()
        .filter(|Event| Event.Type == "Run.State")
        .map(|Event| Event.Payload["State"].clone())
        .collect();
    assert_eq!(
        States,
        [
            json!("Running"),
            json!("AwaitingPermission"),
            json!("Cancelled")
        ]
    );
}

#[tokio::test]
async fn ConcurrentOpenersApplyASchemaStepOnce() {
    use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
    let Dir = tempfile::tempdir().unwrap();
    // Both openers start against the same empty WAL database.
    let Options = SqliteConnectOptions::new()
        .filename(Dir.path().join("armillarium.sqlite3"))
        .create_if_missing(true);
    let mut Empty = SqliteConnection::connect_with(&Options).await.unwrap();
    let Mode: String = sqlx::query_scalar("PRAGMA journal_mode=WAL")
        .fetch_one(&mut Empty)
        .await
        .unwrap();
    assert_eq!(Mode, "wal");
    Empty.close().await.unwrap();
    let (First, Second) = tokio::join!(Store::Open(Dir.path()), Store::Open(Dir.path()));
    let (First, Second) = (First.unwrap(), Second.unwrap());
    First.Close().await;
    Second.Close().await;
    let Pool = Connect(Dir.path()).await;
    let Version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&Pool)
        .await
        .unwrap();
    assert_eq!(Version, ArmillaryStore::SchemaVersion as i64);
    Pool.close().await;
}

#[tokio::test]
async fn DatabaseOutsideTheKnownSchemaRangeIsRefused() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(Dir.path()).unwrap();
    // Tables without a schema version predate the baseline.
    let Pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Dir.path().join("armillarium.sqlite3"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql("CREATE TABLE Sessions(Id TEXT PRIMARY KEY)")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    let Fault = Store::Open(Dir.path()).await.err().unwrap();
    assert_eq!(Fault.Code, "Storage.Incompatible");
    let Pool = Connect(Dir.path()).await;
    let Tables: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type='table'")
        .fetch_one(&Pool)
        .await
        .unwrap();
    assert_eq!(Tables, 1);
    sqlx::raw_sql(&format!(
        "PRAGMA user_version={}",
        ArmillaryStore::SchemaVersion + 1
    ))
    .execute(&Pool)
    .await
    .unwrap();
    Pool.close().await;
    assert_eq!(
        Store::Open(Dir.path()).await.err().unwrap().Code,
        "Storage.Incompatible"
    );
}

#[tokio::test]
async fn ScopedLookupsUseIndexesAndCancellationFindsOwnedProviderWork() {
    use sqlx::Row;
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store.AcceptRun("s", "k", &Input("Ask")).await.unwrap();
    Store
        .Journal("s", &Run.Id)
        .Transition(RunState::Interrupted, None)
        .await
        .unwrap();
    let Pool = Connect(Dir.path()).await;
    for (Query, Index) in [
        (
            "SELECT Body FROM Messages WHERE SessionId='s' AND Ordinal>0 ORDER BY Ordinal",
            "MessageSession",
        ),
        (
            "SELECT Body FROM Messages WHERE RunId='r' ORDER BY Ordinal",
            "MessageRun",
        ),
        (
            "SELECT Payload FROM Events WHERE SessionId='s' AND Kind='k' ORDER BY Sequence DESC LIMIT 1",
            "EventSessionKind",
        ),
        (
            "SELECT 1 FROM Runs WHERE EXISTS(SELECT 1 FROM GatewayCalls c JOIN GatewayAttempts a ON a.CallId=c.Id WHERE c.OwnerRun=Runs.Id AND a.State IN ('Dispatched','Streaming','Uncertain'))",
            "GatewayCallOwnerRun",
        ),
    ] {
        let Plan: Vec<String> = sqlx::query(&format!("EXPLAIN QUERY PLAN {Query}"))
            .fetch_all(&Pool)
            .await
            .unwrap()
            .iter()
            .map(|Row| Row.get("detail"))
            .collect();
        assert!(
            Plan.iter().any(|Step| Step.contains(Index)),
            "{Query}: {Plan:?}"
        );
    }
    let Intents = || async {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM RunCancelIntents WHERE RunId=?")
            .bind(&Run.Id)
            .fetch_one(&Pool)
            .await
            .unwrap()
    };
    // An Agent's provider call names the same Run but is not owned by it.
    for (Call, Owner) in [
        ("foreign", json!({"Kind":"Agent","RunId":Run.Id})),
        (
            "owned",
            json!({"Kind":"Run","SessionId":"s","RunId":Run.Id}),
        ),
    ] {
        sqlx::query(
            "INSERT INTO GatewayCalls(Id,Request,Body,Consumer,CreatedMs) VALUES(?,'{}',?,'c',1)",
        )
        .bind(Call)
        .bind(json!({"Spec":{"Intent":{"Owner":Owner}}}).to_string())
        .execute(&Pool)
        .await
        .unwrap();
    }
    let Owners: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT Id,OwnerRun FROM GatewayCalls ORDER BY Id")
            .fetch_all(&Pool)
            .await
            .unwrap();
    assert_eq!(
        Owners,
        [
            ("foreign".into(), None),
            ("owned".into(), Some(Run.Id.clone()))
        ]
    );
    let Dispatch = |Call: &'static str| {
        sqlx::query("INSERT INTO GatewayAttempts(Id,CallId,Number,State,InstanceId,Consumer,CreatedMs,Admission,Body) VALUES(?,?,1,'Dispatched','i','c',1,'{}','{}')")
            .bind(format!("attempt-{Call}"))
            .bind(Call)
            .execute(&Pool)
    };
    Dispatch("foreign").await.unwrap();
    Store.RequestRunCancel(&Run.Id).await.unwrap();
    assert_eq!(Intents().await, 0);
    Dispatch("owned").await.unwrap();
    Store.RequestRunCancel(&Run.Id).await.unwrap();
    assert_eq!(Intents().await, 1);
    Pool.close().await;
}

#[tokio::test]
async fn ReconciliationChecksArtifactOwnershipWithoutReadingContent() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    Store
        .CreateSession(
            "other",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .PublishArtifact("absent", b"evidence", "text/plain", json!({}))
            .await
            .unwrap_err()
            .Code,
        "Session.NotFound"
    );
    assert_eq!(
        std::fs::read_dir(Dir.path().join("artifacts"))
            .unwrap()
            .count()
            + std::fs::read_dir(Dir.path().join("staging"))
                .unwrap()
                .count(),
        0
    );
    let (Run, _) = Store.AcceptRun("s", "k", &Input("write")).await.unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let Call = ToolCall {
        Id: "Effect".into(),
        Name: "Fixture.Write".into(),
        Arguments: json!({}),
    };
    Journal
        .BeginCall(
            &Call,
            &SideEffect::Reconcile,
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    Journal
        .Transition(RunState::Interrupted, None)
        .await
        .unwrap();
    assert_eq!(
        Store.Run(&Run.Id).await.unwrap().State,
        RunState::ReconcileRequired
    );
    let Foreign = Store
        .PublishArtifact("other", b"foreign", "text/plain", json!({}))
        .await
        .unwrap();
    let Owned = Store
        .PublishArtifact("s", b"evidence", "text/plain", json!({}))
        .await
        .unwrap();
    assert_eq!(Store.Artifact("s", &Owned.Id).await.unwrap().1, b"evidence");
    {
        use tokio::io::AsyncReadExt;
        let (Reference, mut File) = Store.OpenArtifact("s", &Owned.Id).await.unwrap();
        assert_eq!(Reference, Owned);
        let mut Content = Vec::new();
        File.read_to_end(&mut Content).await.unwrap();
        assert_eq!(Content, b"evidence");
    }
    let OpenFault = |Id: &str| {
        let (Store, Id) = (Store.clone(), Id.to_owned());
        async move {
            Store
                .OpenArtifact("s", &Id)
                .await
                .err()
                .map(|Error| Error.Code)
        }
    };
    assert_eq!(
        OpenFault(&Foreign.Id).await.as_deref(),
        Some("Artifact.NotFound")
    );
    let Result = |Artifact: &ArtifactRef| ToolResult {
        Skill: None,
        CallId: "Effect".into(),
        Name: "Fixture.Write".into(),
        Content: json!({"verified":true}),
        IsError: false,
        Artifacts: vec![Artifact.clone()],
        Receipt: None,
    };
    assert_eq!(
        Store
            .Reconcile(&Run.Id, &Result(&Foreign), "checked")
            .await
            .unwrap_err()
            .Code,
        "Artifact.NotFound"
    );
    let Content = Dir.path().join("artifacts").join(&Owned.Sha256);
    std::fs::remove_file(&Content).unwrap();
    assert_eq!(
        Store
            .Reconcile(&Run.Id, &Result(&Owned), "checked")
            .await
            .unwrap_err()
            .Code,
        "Artifact.Missing"
    );
    assert_eq!(
        OpenFault(&Owned.Id).await.as_deref(),
        Some("Artifact.Missing")
    );
    std::fs::write(&Content, b"short").unwrap();
    assert_eq!(
        OpenFault(&Owned.Id).await.as_deref(),
        Some("Artifact.Corrupt")
    );
    assert_eq!(
        Store
            .Reconcile(&Run.Id, &Result(&Owned), "checked")
            .await
            .unwrap_err()
            .Code,
        "Artifact.Corrupt"
    );
    // Reconciliation checks the record and the stored size, never the content.
    std::fs::write(&Content, b"EVIDENCE").unwrap();
    assert_eq!(OpenFault(&Owned.Id).await, None);
    assert_eq!(
        Store
            .Reconcile(&Run.Id, &Result(&Owned), "checked")
            .await
            .unwrap()
            .State,
        RunState::Interrupted
    );
    assert_eq!(
        Store.Artifact("s", &Owned.Id).await.unwrap_err().Code,
        "Artifact.Corrupt"
    );
}

#[tokio::test]
async fn SubscriptionsReportCommittedChangesOfTheirTopicAndLeaveNoEntryBehind() {
    use ArmillaryStore::Topic;
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    Store
        .CreateSession(
            "other",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .Subscribe(Topic::Session("absent".into()))
            .await
            .err()
            .unwrap()
            .Code,
        "Session.NotFound"
    );
    assert_eq!(Store.SubscribedTopics(), 0);
    let mut Session = Store.Subscribe(Topic::Session("s".into())).await.unwrap();
    let mut Second = Store.Subscribe(Topic::Session("s".into())).await.unwrap();
    let mut Approvals = Store.Subscribe(Topic::Approvals).await.unwrap();
    assert_eq!(Store.SubscribedTopics(), 2);
    let mut Runs = Store.Subscribe(Topic::Runs).await.unwrap();
    let mut Inputs = Store.Subscribe(Topic::SessionInputs).await.unwrap();
    let Quiet = Duration::from_millis(150);

    // Another Session's change is not this topic's change.
    Store
        .SetSessionState("other", SessionState::Pausing)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Quiet, Session.Changed())
            .await
            .is_err()
    );

    // A queued Run cannot await permission: the approval row is written and
    // then rolled back with its transaction, so nothing is reported.
    let (Run, _) = Store.AcceptRun("s", "k", &Input("Ask")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), Session.Changed())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), Runs.Changed())
        .await
        .unwrap();
    assert!(tokio::time::timeout(Quiet, Inputs.Changed()).await.is_err());
    Store
        .EnqueueInput(
            "s",
            "Queued",
            &serde_json::from_value(json!({"Input":"Later","Priority":"Next"})).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), Inputs.Changed())
        .await
        .unwrap();
    assert!(tokio::time::timeout(Quiet, Runs.Changed()).await.is_err());
    tokio::time::timeout(Duration::from_secs(3), Session.Changed())
        .await
        .unwrap();
    drop((Runs, Inputs));
    let Call = ToolCall {
        Id: "Call".into(),
        Name: "Fixture.Write".into(),
        Arguments: json!({}),
    };
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .Approval(
                &Call,
                None,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
                None,
                &tokio_util::sync::CancellationToken::new()
            )
            .await
            .unwrap_err()
            .Code,
        "Run.InvalidTransition"
    );
    assert!(
        tokio::time::timeout(Quiet, Approvals.Changed())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Quiet, Session.Changed())
            .await
            .is_err()
    );

    // Changes committed before the wait are not missed, and several of them
    // complete one wait.
    let Journal = Store.Journal("s", &Run.Id);
    Journal.Emit("Extension.One", json!({})).await.unwrap();
    Journal.Emit("Extension.Two", json!({})).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), Session.Changed())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Quiet, Session.Changed())
            .await
            .is_err()
    );
    tokio::time::timeout(Duration::from_secs(3), Second.Changed())
        .await
        .unwrap();

    // Pause is a change of the Session record.
    Store
        .SetSessionState("s", SessionState::Pausing)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), Session.Changed())
        .await
        .unwrap();

    drop(Session);
    assert_eq!(Store.SubscribedTopics(), 2);
    drop(Second);
    assert_eq!(Store.SubscribedTopics(), 1);
    drop(Approvals);
    assert_eq!(Store.SubscribedTopics(), 0);
}

/// Polls `operation` until it has returned pending `polls` times, then drops it.
async fn AbandonAfter<T>(Operation: impl Future<Output = T>, Polls: usize) {
    let mut Operation = std::pin::pin!(Operation);
    let mut Remaining = Polls;
    std::future::poll_fn(|Context| {
        if Operation.as_mut().poll(Context).is_pending() {
            Remaining -= 1;
            if Remaining > 0 {
                return std::task::Poll::Pending;
            }
        }
        std::task::Poll::Ready(())
    })
    .await
}

#[tokio::test]
async fn WriteAbandonedAtAnySuspensionLeavesTheNextWriterUnblockedAndItsCommitReported() {
    use ArmillaryServerPorts::Gateway::Ledger::GatewayLedger;
    use ArmillaryStore::Topic;
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store
        .CreateSession(
            "s",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    Store
        .CreateSession(
            "other",
            "a",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let mut Watched = Store.Subscribe(Topic::Session("s".into())).await.unwrap();
    let Toggled = |State: &SessionState| match State {
        SessionState::Active => SessionState::Paused,
        _ => SessionState::Active,
    };
    for Polls in 1..=24 {
        let Before = Store.Session("s").await.unwrap().State;
        // A transaction that takes the write lock when it opens, and one that
        // reads before it writes, each dropped at the same depth.
        AbandonAfter(Store.RecoverGatewayAttempts(2000), Polls).await;
        AbandonAfter(Store.SetSessionState("s", Toggled(&Before)), Polls).await;
        // The next writer reads before it writes, so it fails at once if a
        // transaction of this Store still holds the write lock.
        let Other = Store.Session("other").await.unwrap().State;
        Store
            .SetSessionState("other", Toggled(&Other))
            .await
            .unwrap_or_else(|Fault| panic!("write after {Polls} polls: {Fault:?}"));
        // The abandoned write has ended by now: either it never committed, or
        // its commit is visible and was reported.
        if Store.Session("s").await.unwrap().State != Before {
            tokio::time::timeout(Duration::from_secs(3), Watched.Changed())
                .await
                .unwrap_or_else(|_| {
                    panic!("commit abandoned after {Polls} polls was not reported")
                });
        }
    }
    Store.Close().await;
}

#[tokio::test]
async fn HistorySearchAdvancesAcrossAnEmptyWindowAndDoesNotRepeatNewMessages() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    for Session in ["history", "unrelated"] {
        Store
            .CreateSession(
                Session,
                "a",
                &Snapshot,
                &ArmillaryStore::SessionTerms::Persistent(),
            )
            .await
            .unwrap();
    }
    let Request: RunRequest = serde_json::from_value(json!({"Input":"Fixture"})).unwrap();
    let (Run, _) = Store.AcceptRun("history", "Run", &Request).await.unwrap();
    let (Other, _) = Store.AcceptRun("unrelated", "Run", &Request).await.unwrap();
    let Journal = Store.Journal("history", &Run.Id);
    let Message = |Index: &str, Value: &str| {
        let mut Message = ArmillaryServerPorts::TextMessage("User", Value);
        Message.Id = format!("message-{Index}");
        Message
    };
    Journal
        .AppendMessage(&Message("original", &format!("{}查找", "甲".repeat(450))))
        .await
        .unwrap();
    for Index in 0..160 {
        Journal
            .AppendMessage(&Message(&Index.to_string(), "a regular message"))
            .await
            .unwrap();
    }
    Store
        .Journal("unrelated", &Other.Id)
        .AppendMessage(&Message("unrelated", "查找"))
        .await
        .unwrap();

    let Empty = Store.SessionHistory("history", None, "查找").await.unwrap();
    assert!(Empty.Items.is_empty());
    let Second = Store
        .SessionHistory(
            "history",
            Some(Empty.Before.unwrap().parse().unwrap()),
            "查找",
        )
        .await
        .unwrap();
    assert_eq!(Second.Items.len(), 1);
    assert_eq!(Second.Items[0].MessageId, "message-original");
    assert!(Second.Items[0].Preview.ends_with("查找") && Second.Items[0].Truncated);
    assert!(Second.Before.is_none());

    let First = Store.SessionHistory("history", None, "").await.unwrap();
    assert_eq!(First.Items.len(), 40);
    Journal
        .AppendMessage(&Message("new", "newly arrived"))
        .await
        .unwrap();
    let Older = Store
        .SessionHistory("history", Some(First.Before.unwrap().parse().unwrap()), "")
        .await
        .unwrap();
    assert_eq!(Older.Items[0].MessageId, "message-119");
    assert!(Older.Items.iter().all(|Item| {
        First
            .Items
            .iter()
            .all(|Prior| Prior.Ordinal != Item.Ordinal)
    }));
    Store.Close().await;
}

#[tokio::test]
async fn SessionBranchCopiesTheSelectedPrefixWithoutCreatingOrReplayingRuns() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    let Terms = ArmillaryStore::SessionTerms::Persistent();
    Store
        .CreateSession("history", "a", &Snapshot, &Terms)
        .await
        .unwrap();
    let Source = Store.Session("history").await.unwrap();
    let Request: RunRequest = serde_json::from_value(json!({"Input":"initial question"})).unwrap();
    let (Run, _) = Store.AcceptRun(&Source.Id, "Run", &Request).await.unwrap();
    let Journal = Store.Journal(&Source.Id, &Run.Id);
    let Cut = ArmillaryServerPorts::TextMessage("Assistant", "selected answer");
    let Later = ArmillaryServerPorts::TextMessage("User", "after the boundary");
    Journal.AppendMessage(&Cut).await.unwrap();
    Journal.AppendMessage(&Later).await.unwrap();

    let Boundary = SessionBranchRequest {
        ThroughMessageId: Cut.Id.clone(),
    };
    let (First, Second) = tokio::join!(
        Store.CreateBranch("Child", &Source, &Boundary, Snapshot.clone(), &Terms),
        Store.CreateBranch("Child", &Source, &Boundary, Snapshot.clone(), &Terms),
    );
    let First = First.unwrap();
    assert_eq!(First, Second.unwrap());
    assert_eq!(First.Lineage.ParentSessionId, Source.Id);
    assert_eq!(First.Lineage.ThroughMessageId, Cut.Id);
    assert_eq!(First.Lineage.MessageCount, 2);
    assert_eq!(
        Store
            .CreateBranch(
                "Child",
                &Source,
                &SessionBranchRequest {
                    ThroughMessageId: Later.Id
                },
                Snapshot,
                &Terms,
            )
            .await
            .unwrap_err()
            .Code,
        "Idempotency.Conflict"
    );
    let Child = Store.Snapshot("Child").await.unwrap();
    assert_eq!(Child["Runs"], json!([]));
    assert_eq!(Child["Messages"].as_array().unwrap().len(), 2);
    assert_eq!(Child["Messages"][1]["Blocks"][0]["Text"], "selected answer");
    assert_ne!(Child["Messages"][1]["Id"], Cut.Id);
    assert_eq!(
        Store.Snapshot("history").await.unwrap()["Messages"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    Store.Close().await;
}

#[tokio::test]
async fn IdenticalHistoryArtifactsReuseTheReceiptWithinOneSession() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    for Session in ["history", "isolated"] {
        Store
            .CreateSession(
                Session,
                "a",
                &Snapshot,
                &ArmillaryStore::SessionTerms::Persistent(),
            )
            .await
            .unwrap();
    }
    let Bytes = br#"{"fixture":"original"}"#;
    let (First, Retry) = tokio::join!(
        Store.PublishArtifactOnce("history", Bytes, "application/json", json!({})),
        Store.PublishArtifactOnce("history", Bytes, "application/json", json!({})),
    );
    let First = First.unwrap();
    assert_eq!(Retry.unwrap(), First);
    assert!(Store.Artifact("isolated", &First.Id).await.is_err());
    Store.Close().await;
    let Reopened = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Reopened.Artifact("history", &First.Id).await.unwrap().1,
        Bytes
    );
    Reopened.Close().await;
}

#[tokio::test]
async fn LanguageSelectionsAreAtomicExactAndFrozen() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Legacy = Seed(&Store).await;
    assert_eq!(
        Legacy.Prompts["System"]
            .Reference
            .as_ref()
            .unwrap()
            .Language,
        None
    );
    let Def = json!({"Id":"Review","Revision":1,"x-editor-note":"Retain","Variables":["path"],"Variants":{
        "EN":"Describe the observed failure.","la":"Describe the observed failure.","zh-cn":"列出 {{path}} 的触发条件。"}});
    let Accepted = Store
        .PublishConfig("Prompts", 0, Def.clone())
        .await
        .unwrap();
    assert_eq!(Accepted["x-editor-note"], "Retain");
    assert_eq!(Accepted["Variants"]["zh-CN"], Def["Variants"]["zh-cn"]);
    for Bad in [
        json!({"EN":"a","en":"b"}),
        json!({"x-toolongsubtag":"a"}),
        json!({"bad-tag-!":"a"}),
        json!({"en":"{{other}}"}),
        json!({"en":"{{path"}),
        json!({"en":" "}),
        json!({}),
    ] {
        let mut Next = Accepted.clone();
        Next["Revision"] = 2.into();
        Next["Variants"] = Bad;
        assert!(Store.PublishConfig("Prompts", 1, Next).await.is_err());
    }
    assert_eq!(
        Store
            .LatestConfig("Prompts", "Review")
            .await
            .unwrap()
            .Revision,
        1
    );
    let Slot = json!({"Mode":"Reference","Reference":{"Id":"Review","Language":"en"}});
    let mut Recipe = serde_json::to_value(&Legacy.Recipe).unwrap();
    {
        let Obj = Recipe.as_object_mut().unwrap();
        Obj.remove("Id");
        Obj.remove("Revision");
    }
    Recipe["Prompts"] = json!({"System":Slot,"Compact":Slot});
    let Family = json!({"Id":"check","Revision":1,"Root":Recipe,"Branches":{"cn":{"Prompts":{"System":{"Reference":{"Language":"ZH-cn"}}}},"latin":{"Prompts":{"System":{"Reference":{"Language":"la"}}}}}});
    Store
        .PublishConfig("RecipeFamilies", 0, Family.clone())
        .await
        .unwrap();
    for Tag in [Value::Null, json!("zh")] {
        let mut Rejected = Family.clone();
        Rejected["Revision"] = 2.into();
        Rejected["Branches"]["cn"]["Prompts"]["System"]["Reference"]["Language"] = Tag;
        let Error = Store
            .PublishConfig("RecipeFamilies", 1, Rejected)
            .await
            .unwrap_err();
        assert_eq!(Error.Params["Purpose"], "System");
        assert_eq!(Error.Params["Available"], json!(["en", "la", "zh-CN"]));
    }
    let Key = |Id: &str| VersionRef {
        Id: Id.into(),
        Revision: 1,
    };
    let Empty = BTreeMap::new();
    let En = Store.Resolve(&Key("check"), &Empty).await.unwrap();
    let La = Store.Resolve(&Key("check@latin"), &Empty).await.unwrap();
    assert_eq!(En.Prompts["System"].Sha256, La.Prompts["System"].Sha256);
    assert_ne!(
        En.Prompts["System"].Reference,
        La.Prompts["System"].Reference
    );
    assert_eq!(
        Store
            .Resolve(&Key("check@cn"), &Empty)
            .await
            .unwrap_err()
            .Code,
        "Prompt.MissingVariable"
    );
    let Cn = Store
        .Resolve(
            &Key("check@cn"),
            &BTreeMap::from([("path".into(), "src".into())]),
        )
        .await
        .unwrap();
    assert_eq!(Cn.Prompts["System"].Content, "列出 src 的触发条件。");
    assert_eq!(
        Cn.Prompts["System"]
            .Reference
            .as_ref()
            .unwrap()
            .Language
            .as_deref(),
        Some("zh-CN")
    );
    assert_eq!(Cn.Prompts["Compact"], En.Prompts["Compact"]);
    let mut Next = Accepted.clone();
    Next["Revision"] = 2.into();
    Next["Variants"]["en"] = "Revised".into();
    Store.PublishConfig("Prompts", 1, Next).await.unwrap();
    // The family names its prompt by ID: a new resolution takes the newest revision in the same language.
    let Revised = Store.Resolve(&Key("check"), &Empty).await.unwrap().Prompts;
    assert_eq!(Revised["System"].Reference.as_ref().unwrap().Revision, 2);
    assert_eq!(
        Revised["System"]
            .Reference
            .as_ref()
            .unwrap()
            .Language
            .as_deref(),
        Some("en")
    );
    assert_eq!(Revised["System"].Content, "Revised");
    assert_eq!(Revised["Compact"], Revised["System"]);
    assert_eq!(
        Store
            .PublishConfig("Prompts", 0, Def)
            .await
            .unwrap_err()
            .Code,
        "Config.RevisionConflict"
    );
}

#[tokio::test]
async fn KeyStatusSurvivesIssueLookupAndRevocation() {
    use ArmillaryProtocol::{KeyCreate, KeyStatus, PrincipalCreate};
    let Directory = tempfile::tempdir().unwrap();
    let Store = Store::Open(Directory.path()).await.unwrap();
    let Grant = json!({"Kind":"Ids","Ids":[]});
    let Access = serde_json::from_value(
        json!({"Scopes":[],"Grants":{"Models":Grant,"Recipes":Grant,"Workspaces":Grant}}),
    )
    .unwrap();
    let Principal = PrincipalCreate {
        Id: "owner".into(),
        Name: "Owner".into(),
        Access,
    };
    Store.CreatePrincipal(&Principal, None).await.unwrap();
    let Create = KeyCreate {
        Name: "Fixture".into(),
        Access: Principal.Access,
        ExpiresAt: None,
    };
    let Key = Store
        .CreateKey("owner", "k1", "test-verifier", &Create, None)
        .await
        .unwrap();
    assert_eq!(Key.Status, KeyStatus::Active);
    assert_eq!(Store.Keys("owner", None, 5).await.unwrap().Items[0], Key);
    assert_eq!(
        Store.StoredKey("k1").await.unwrap().unwrap().Verifier,
        "test-verifier"
    );
    assert_eq!(
        Store.RevokeKey("owner", "k1").await.unwrap().Status,
        KeyStatus::Revoked
    );
}

#[tokio::test]
async fn SchemaStepMovesReferenceRevisionsIntoTheSnapshotTable() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    Store.Close().await;
    // Start from the actual baseline. Lowering user_version on today's schema
    // would also replay later table renames and additions a second time.
    let Dir = tempfile::tempdir().unwrap();
    std::fs::File::create(Dir.path().join("armillarium.sqlite3")).unwrap();
    let Pool = Connect(Dir.path()).await;
    for Step in [
        include_str!("../schema/Baseline.sql"),
        include_str!("../schema/37-ProviderDrivers.sql"),
        include_str!("../schema/38-SnapshotBindingDrivers.sql"),
    ] {
        sqlx::raw_sql(Step).execute(&Pool).await.unwrap();
    }
    let Body = serde_json::to_string(&Snapshot).unwrap();
    for Id in ["s", "t"] {
        sqlx::query("INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot) VALUES(?,'Ready','a',?)")
            .bind(Id)
            .bind(&Body)
            .execute(&Pool)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO Runs(Id,SessionId,State,Request,Snapshot,IdemKey,RequestHash) VALUES('run','s','Completed','{}',?,'k','hash')")
        .bind(Body).execute(&Pool).await.unwrap();
    // Before step 39 a stored snapshot named the revision in each reference.
    for (Table, Rows) in [("Sessions", "Id='s'"), ("Runs", "SessionId='s'")] {
        sqlx::raw_sql(&format!(
            r#"UPDATE {Table} SET Snapshot=json_set(Snapshot,
                '$.Binding.Instance',json('{{"Id":"local","Revision":1}}'),
                '$.Recipe.ModelRoute',json('{{"Id":"brain","Revision":1}}'),
                '$.Recipe.Prompts.System.Reference',json('{{"Id":"main","Revision":1}}'),
                '$.ConfigurationRevisions',json('{{"Instances":{{"local":1}}}}')) WHERE {Rows}"#
        ))
        .execute(&Pool)
        .await
        .unwrap();
    }
    // A reference whose revision differs from the recorded one: step 39 leaves
    // it, step 40 keeps the recorded revision.
    sqlx::raw_sql(
        r#"UPDATE Sessions SET Snapshot=json_set(Snapshot,
            '$.Binding.Instance',json('{"Id":"local","Revision":1}'),
            '$.ConfigurationRevisions',json('{"Instances":{"local":2}}')) WHERE Id='t'"#,
    )
    .execute(&Pool)
    .await
    .unwrap();
    sqlx::raw_sql("PRAGMA user_version=38")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Close().await;
    let Pool = Connect(Dir.path()).await;
    let Version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&Pool)
        .await
        .unwrap();
    assert_eq!(Version, ArmillaryStore::SchemaVersion as i64);
    let Stored = |Query: String| {
        let Pool = Pool.clone();
        async move {
            let Text: String = sqlx::query_scalar(&Query).fetch_one(&Pool).await.unwrap();
            serde_json::from_str::<Value>(&Text).unwrap()
        }
    };
    for Query in [
        "SELECT Snapshot FROM Sessions WHERE Id='s'".to_owned(),
        "SELECT Snapshot FROM Runs WHERE Id='run'".to_owned(),
    ] {
        let Migrated = Stored(Query).await;
        assert_eq!(Migrated["Binding"]["Instance"], json!({"Id":"local"}));
        assert_eq!(Migrated["Recipe"]["ModelRoute"], json!({"Id":"brain"}));
        assert_eq!(
            Migrated["Recipe"]["Prompts"]["System"]["Reference"],
            json!({"Id":"main"})
        );
        assert_eq!(
            Migrated["ConfigurationRevisions"],
            json!({"Instances":{"local":1},"Routes":{"brain":1},"Prompts":{"main":1}})
        );
        let Typed: SessionSnapshot = serde_json::from_value(Migrated.clone()).unwrap();
        assert_eq!(
            ArmillaryServerPorts::Configuration::FrozenRevision(
                &Typed,
                "Instances",
                &Typed.Binding.Instance
            )
            .unwrap()
            .Revision,
            1
        );
        ValidateDocument("SessionSnapshot", &Migrated).unwrap();
    }
    let Kept = Stored("SELECT Snapshot FROM Sessions WHERE Id='t'".into()).await;
    assert_eq!(Kept["Binding"]["Instance"], json!({"Id":"local"}));
    assert_eq!(Kept["ConfigurationRevisions"]["Instances"]["local"], 2);
    Pool.close().await;
}

#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
