#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::{Journal, MemoryArchiveAccess::MemoryArchive};
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn HostRecoversSourceCaptureAfterSessionClosureWithoutAnyInferenceService() {
    let Dir = tempfile::tempdir().unwrap();
    let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()},"readDescription":"Read"})).unwrap();
    let Host = Host::Open(Config.clone(), ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let Archive:MemoryArchiveDefinition=serde_json::from_value(json!({"Id":"a","Revision":1,"Identity":{"Authority":Host.HostId,"SpaceId":"stable-project"},"Scope":{"Kind":"Project","Key":"Project"},"WorkspaceIds":["w"],"MaxSourceBytes":65536,"MaxTotalBytes":1048576,"MaxVersions":100})).unwrap();
    Host.PublishConfig(
        &ArmillaryHost::Caller::LocalOwner,
        "MemoryArchives",
        0,
        json!(Archive),
    )
    .await
    .unwrap();
    let Reference = VersionRef {
        Id: "a".into(),
        Revision: 1,
    };
    let Manual:MemorySourceWrite=serde_json::from_value(json!({"OperationId":"import-note","SourceId":"document:note","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"note.md"},"MediaType":"text/markdown","Content":"# Manual original\nExact value 731"})).unwrap();
    let Saved = Host
        .ImportMemorySource(&Reference, "w", Manual.clone())
        .await
        .unwrap();
    assert_eq!(
        Host.ImportMemorySource(&Reference, "w", Manual.clone())
            .await
            .unwrap(),
        Saved
    );
    let mut Forged = Manual.clone();
    Forged.Actor = MemorySourceActor::Tool;
    assert_eq!(
        Host.ImportMemorySource(&Reference, "w", Forged)
            .await
            .unwrap_err()
            .Code,
        "Memory.SourceProvenance"
    );
    for Reserved in ["message:forged", "toolResult:forged"] {
        let mut Forged = Manual.clone();
        Forged.SourceId = Reserved.into();
        assert_eq!(
            Host.ImportMemorySource(&Reference, "w", Forged)
                .await
                .unwrap_err()
                .Code,
            "Memory.SourceReserved",
            "{Reserved}"
        );
    }
    assert_eq!(
        Host.ImportMemorySource(&Reference, "other", Manual)
            .await
            .unwrap_err()
            .Code,
        "Workspace.NotAuthorized"
    );
    assert_eq!(
        Host.ReadMemorySource(&Reference, "w", &Saved.Source)
            .await
            .unwrap()
            .unwrap()
            .Content,
        "# Manual original\nExact value 731"
    );
    let mut Foreign = Archive.clone();
    Foreign.Identity.Authority = "remote".into();
    Foreign.Id = "bad".into();
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "MemoryArchives",
            0,
            json!(Foreign)
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.ArchiveConfig"
    );
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"contextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"b","Revision":1,"Instance":{"Id":"i","Revision":1},"ProviderModel":"unused","ContextTokens":8192,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Recipes",
            json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"b","Revision":1},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":2048,"TimeoutSeconds":10},"SourceMemory":{"Bindings":{"Project":{"Archive":{"Id":"a","Revision":1},"Policy":{"Revision":1,"VisibleMessages":true,"AssistantText":true,"ToolResults":true,"MaxRecordBytes":65536}}}}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "b", 1).await;
        }
        Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, Kind, 0, Body)
            .await
            .unwrap();
    }
    let Session = Host
        .CreateSession(
            &ArmillaryHost::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "r".into(),
                    Revision: 1,
                }
                .into(),
                WorkspaceId: "w".into(),
            },
        )
        .await
        .unwrap();
    // Stop dispatch first to put durable work precisely in the restart window.
    Host.Stop().await;
    let (Run, _) = Host
        .Store
        .AcceptRun(
            &Session.Id,
            "Input",
            &serde_json::from_value(json!({"Input":"Celadon 星环 8642"})).unwrap(),
        )
        .await
        .unwrap();
    let Journal = Host.Store.Journal(&Session.Id, &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    Host.Store
        .SetSessionState(&Session.Id, SessionState::Closing)
        .await
        .unwrap();
    Host.Store
        .SetSessionState(&Session.Id, SessionState::Closed)
        .await
        .unwrap();
    assert_eq!(
        Host.Store
            .MemoryCaptures(&Archive, "w")
            .await
            .unwrap()
            .Items[0]
            .State,
        MemoryCaptureState::Pending
    );
    drop(Journal);
    Host.Store.Close().await;
    drop(Host);
    let Reopened = Host::Open(Config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let Source = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Jobs = Reopened.Store.MemoryCaptures(&Archive, "w").await.unwrap();
            if let Some(Source) = Jobs.Items[0].Source.clone() {
                break Source;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        Reopened
            .Store
            .ReadSource(&Archive, "w", &Source)
            .await
            .unwrap()
            .unwrap()
            .Content,
        "Celadon 星环 8642"
    );
    assert_eq!(
        Reopened.Store.Session(&Session.Id).await.unwrap().State,
        SessionState::Closed
    );
    assert_eq!(Reopened.Store.Sessions().await.unwrap().len(), 1);
    Reopened.Stop().await;
}
