#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use serde_json::json;
use std::collections::BTreeMap;

fn Config(Root: &std::path::Path) -> HostConfig {
    HostConfig {
        DisplayName: "Test Host".into(),
        SessionCron: None,
        TimeZone: None,
        Intervals: Default::default(),
        CapabilityDescription: None,
        Jobs: None,
        Worktrees: None,
        DataDir: Root.join("data"),
        Secrets: BTreeMap::new(),
        Workspaces: BTreeMap::from([("work".into(), Root.into())]),
        Workers: vec![],
        LocalPlugins: vec![],
        ResearchEgress: Default::default(),
        McpServers: vec![],
        ReadDescription: "Read configured workspace text".into(),
        ToolDescriptions: Default::default(),
        Execution: None,
        DeviceLeaseDays: 90,
        TransferQuotaBytes: 20 << 30,
        ShellsPerSession: 8,
        SandboxInventory: None,
    }
}
async fn Seed(Host: &Host) {
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        }
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn AgentConfigurationIsFrozenWithoutChangingLegacySnapshots() {
    let Temp = tempfile::tempdir().unwrap();
    let Host = Host::Open(
        Config(Temp.path()),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(Host.Meta().DisplayName.as_deref(), Some("Test Host"));
    Seed(&Host).await;
    assert!(
        Host.Meta()
            .Features
            .iter()
            .any(|Feature| Feature == "SessionAgents")
    );
    // Imported definitions are frozen along with their dependency closure.
    Host.Store.PublishConfig("Agents", 0, json!({
        "Id":"reader","Revision":1,"ModelRoute":{"Id":"brain"},
        "Prompt":{"Mode":"None"},"Tools":["Read"],"Delegates":[],
        "Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20,"MaxTokensPerTurn":512}
    })).await.unwrap();
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["Agents"] = json!({"Bindings":{"reader":{"Id":"reader"}},"MaxAgents":4,"MaxActiveExecutions":2,"MaxDepth":2,"MaxExecutions":8,"MaxInboxMessages":4,"MaxInboxBytes":4096,"MaxTranscriptBytes":131072});
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        1,
        Recipe,
    )
    .await
    .unwrap();
    let Configured = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 2,
                }
                .into(),
                WorkspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    assert!(
        Host.Store
            .SessionSnapshot(&Configured.Id)
            .await
            .unwrap()
            .AgentDefinitions
            .is_some()
    );
    let Legacy = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 1,
                }
                .into(),
                WorkspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    assert!(
        Host.Store
            .SessionSnapshot(&Legacy.Id)
            .await
            .unwrap()
            .Recipe
            .Agents
            .is_none()
    );
    Host.Stop().await;
}
#[tokio::test]
async fn IdentitySurvivesRestartAndExcludesAnotherHost() {
    let Temp = tempfile::tempdir().unwrap();
    let HostConfig = Config(Temp.path());
    let Host = Host::Open(
        HostConfig.clone(),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Id = Host.HostId.clone();
    assert_eq!(
        Host::Open(
            HostConfig.clone(),
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        )
        .await
        .err()
        .unwrap()
        .Code,
        "Server.DataInUse"
    );
    Host.Stop().await;
    Host.Store.Close().await;
    drop(Host);
    let Restarted = Host::Open(
        HostConfig,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(Restarted.HostId, Id);
    Restarted.Stop().await;
}
#[tokio::test]
async fn AcceptedRequestIsReturnedBeforeReboundWorkspaceValidation() {
    let Temp = tempfile::tempdir().unwrap();
    let mut HostConfig = Config(Temp.path());
    let Host = Host::Open(
        HostConfig.clone(),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Seed(&Host).await;
    let Session = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 1,
                }
                .into(),
                WorkspaceId: "work".into(),
            },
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
    // An accepted request survived a crash before dispatch. Startup classifies it interrupted.
    let (Accepted, _) = Host
        .Store
        .AcceptRun(&Session.Id, "same", &Request)
        .await
        .unwrap();
    Host.Stop().await;
    Host.Store.Close().await;
    drop(Host);
    let Other = tempfile::tempdir().unwrap();
    HostConfig
        .Workspaces
        .insert("work".into(), Other.path().into());
    let Host = Host::Open(
        HostConfig,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(
        Host.StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.Id,
            "same",
            Request.clone()
        )
        .await
        .unwrap()
        .Id,
        Accepted.Id
    );
    assert_eq!(
        Host.StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.Id,
            "same",
            RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "changed".into(),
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
        Host.StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.Id,
            "new",
            Request
        )
        .await
        .unwrap_err()
        .Code,
        "Snapshot.Mismatch"
    );
    Host.Stop().await;
}

#[tokio::test]
async fn CommandRecipeCannotOmitExplicitApproval() {
    let Temp = tempfile::tempdir().unwrap();
    let mut Config = Config(Temp.path());
    let Executable = |Path: &str| {
        let Path = std::path::PathBuf::from(Path).canonicalize().unwrap();
        ArmillaryTools::Executable {
            Sha256: ArmillaryServerPorts::Digest(&std::fs::read(&Path).unwrap()),
            Path,
        }
    };
    Config.Execution = Some(ArmillaryTools::ExecutionConfig {
        Driver: "Bubblewrap".into(),
        Launcher: Executable("/usr/bin/bwrap"),
        Programs: BTreeMap::from([("bash".into(), Executable("/usr/bin/bash"))]),
        Description: "Execute approved commands".into(),
        TimeoutSeconds: 3,
        OutputLimitBytes: 4096,
    });
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Seed(&Host).await;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes", 0, json!({"Id":"bad","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Exec"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}})).await.unwrap();
    let Error = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "bad".into(),
                    Revision: 1,
                }
                .into(),
                WorkspaceId: "work".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Permission.ExecApproval");
    Host.Stop().await;
}

#[tokio::test]
async fn AnOpenedArtifactStreamsItsOwnerOnly() {
    use tokio::io::AsyncReadExt;
    let Dir = tempfile::tempdir().unwrap();
    let Host = Host::Open(
        Config(Dir.path()),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Seed(&Host).await;
    let mut Sessions = vec![];
    for _ in 0..2 {
        Sessions.push(
            Host.CreateSession(
                &ArmillaryServerCore::Caller::LocalOwner,
                SessionCreate {
                    Anonymous: None,
                    ApprovalMode: None,
                    Worktree: None,
                    Model: None,
                    Controls: None,
                    Recipe: VersionRef {
                        Id: "Agent".into(),
                        Revision: 1,
                    }
                    .into(),
                    WorkspaceId: "work".into(),
                },
            )
            .await
            .unwrap()
            .Id,
        );
    }
    let Content = vec![7_u8; 200_000];
    let Published = Host
        .Store
        .PublishArtifact(
            &Sessions[0],
            &Content,
            "application/octet-stream",
            json!({}),
        )
        .await
        .unwrap();
    let (Reference, mut File) = Host
        .OpenArtifact(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Sessions[0],
            &Published.Id,
        )
        .await
        .unwrap();
    assert_eq!(Reference, Published);
    let mut Read = vec![];
    File.read_to_end(&mut Read).await.unwrap();
    assert_eq!(Read, Content);
    assert_eq!(ArmillaryServerPorts::Digest(&Read), Reference.Sha256);
    assert_eq!(
        Host.OpenArtifact(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Sessions[1],
            &Published.Id
        )
        .await
        .unwrap_err()
        .Code,
        "Artifact.NotFound"
    );
    Host.Stop().await;
}
