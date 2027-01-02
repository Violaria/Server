#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use ArmillaryServerPorts::{Control, Digest, SessionContext, ToolHost, ToolJournal};
use ArmillaryTools::{Tools, Workers, Workspace};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

#[tokio::test]
async fn ActualCommandEffectSurvivesProcessExitWithPreparedIntent() {
    const Env: &str = "ARMILLARY_EXEC_EFFECT_CRASH_TEST";
    if let Some(Path) = std::env::var_os(Env) {
        let Path = std::path::PathBuf::from(Path);
        let Descriptions = BTreeMap::new();
        let Executable = |Path: &str| ArmillaryTools::Executable {
            Path: Path.into(),
            Sha256: Digest(&std::fs::read(Path).unwrap()),
        };
        let Execution = ArmillaryTools::ExecutionConfig {
            Driver: "Bubblewrap".into(),
            Launcher: Executable("/usr/bin/bwrap"),
            Programs: BTreeMap::from([("bash".into(), Executable("/usr/bin/bash"))]),
            Description: "Execute an approved command".into(),
            TimeoutSeconds: 3,
            OutputLimitBytes: 4096,
        };
        let Host = Host::Open(
            HostConfig {
                DisplayName: "Test Host".into(),
                SessionCron: None,
                TimeZone: None,
                Intervals: Default::default(),
                CapabilityDescription: None,
                Jobs: None,
                Worktrees: None,
                DataDir: Path.join("data"),
                Workspaces: BTreeMap::from([("work".into(), Path.clone())]),
                Secrets: BTreeMap::new(),
                Workers: vec![],
                LocalPlugins: vec![],
                ResearchEgress: Default::default(),
                McpServers: vec![],
                ReadDescription: String::new(),
                ToolDescriptions: Descriptions.clone(),
                Execution: Some(Execution.clone()),
                DeviceLeaseDays: 90,
                TransferQuotaBytes: 20 << 30,
                ShellsPerSession: 8,
                SandboxInventory: None,
            },
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        for (Kind, Body) in [
            (
                "Instances",
                json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
            ),
            (
                "Bindings",
                json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
            ),
            (
                "Recipes",
                json!({"Id":"files","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Exec"],"RequireApproval":["Exec"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
            ),
        ] {
            if Kind == "Recipes" {
                crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
            }
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
                .await
                .unwrap();
        }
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
                        Id: "files".into(),
                        Revision: 1,
                    }
                    .into(),
                    WorkspaceId: "work".into(),
                },
            )
            .await
            .unwrap();
        let (Run, _) = Host
            .Store
            .AcceptRun(
                &Session.Id,
                "Once",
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
        let Context = SessionContext {
            WorktreeId: None,
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: Session.Id.clone(),
            RunId: Run.Id.clone(),
            WorkspaceId: "work".into(),
            Snapshot: Host.Store.SessionSnapshot(&Session.Id).await.unwrap(),
            Control: Arc::new(Control::default()),
        };
        let Tools = Tools::New(
            BTreeMap::from([("work".into(), Workspace::Open(&Path).unwrap())]),
            Workers::default(),
            String::new(),
        )
        .unwrap()
        .WithFileTools(Descriptions)
        .unwrap()
        .WithExecution(Some(Execution))
        .unwrap();
        let Call = ToolCall {
            Id: "Command".into(),
            Name: "Exec".into(),
            Arguments: json!({"Program":"bash","Arguments":["-c","printf 'confirmed command effect' >> proof.txt"]}),
        };
        let Preview = Tools.Prepare(&Context, &Call).await.unwrap().unwrap();
        let Journal = Host.Store.Journal(&Session.Id, &Run.Id);
        Journal
            .BeginPreparedCall(
                &Call,
                &SideEffect::Reconcile,
                Some(&Preview),
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
            )
            .await
            .unwrap();
        let Result = Tools
            .InvokePrepared(&Context, &Call, Some(&Preview), Journal.as_ref())
            .await
            .unwrap();
        assert!(!Result.IsError);
        assert!(Result.Receipt.is_some());
        std::process::exit(73);
    }
    let Dir = tempfile::tempdir().unwrap();
    let Status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ActualCommandEffectSurvivesProcessExitWithPreparedIntent",
            "--nocapture",
        ])
        .env(Env, Dir.path())
        .status()
        .unwrap();
    assert_eq!(Status.code(), Some(73));
    let Store = ArmillaryStore::Store::Open(&Dir.path().join("data"))
        .await
        .unwrap();
    let Run = Store.Recover().await.unwrap().remove(0);
    assert_eq!(Run.State, RunState::ReconcileRequired);
    let Bytes = std::fs::read(Dir.path().join("proof.txt")).unwrap();
    assert_eq!(Bytes, b"confirmed command effect");
    let Events = Store.Events(&Run.SessionId, 0, 128).await.unwrap();
    let Intent = Events
        .iter()
        .find(|Event| Event.Type == "Tool.Intent")
        .unwrap();
    assert_eq!(Intent.Payload["Preview"]["Kind"], "Command");
    assert_eq!(Intent.Payload["Preview"]["Command"]["ProgramId"], "bash");
    assert_eq!(Intent.Payload["Preview"]["Command"]["Network"], "Disabled");
    assert!(!Events.iter().any(|Event| Event.Type == "Tool.Result"));
    assert!(Store.Recover().await.unwrap().is_empty());
    assert_eq!(std::fs::read(Dir.path().join("proof.txt")).unwrap(), Bytes);
}
