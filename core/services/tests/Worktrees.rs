//! Sessions that take a git worktree of their workspace as their directory.
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use ArmillaryServerPorts::Digest;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};

/// Calls the tool the last user message states, then answers.
async fn Chat(Json(Body): Json<Value>) -> impl IntoResponse {
    let Messages = Body["messages"].as_array().unwrap();
    let Last = Messages.last().unwrap();
    let Delta = if Last["role"] == "user" {
        let Call: Value = serde_json::from_str(Last["content"].as_str().unwrap()).unwrap();
        json!({"tool_calls":[{"index":0,"id":"call","type":"function","function":{"name":Call["Name"],"arguments":Call["Arguments"].to_string()}}]})
    } else {
        json!({"content":"Done"})
    };
    let Finish = if Last["role"] == "user" {
        "tool_calls"
    } else {
        "stop"
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":Finish}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}
fn Executable(Path: &str) -> Value {
    json!({"Path":Path,"Sha256":Digest(&std::fs::read(Path).unwrap())})
}
fn Git(Directory: &Path, Arguments: &[&str]) -> String {
    let Output = std::process::Command::new("/usr/bin/git")
        .args(["-c", "user.name=t", "-c", "user.email=t@example.org"])
        .args(Arguments)
        .current_dir(Directory)
        .output()
        .unwrap();
    assert!(
        Output.status.success(),
        "{}",
        String::from_utf8_lossy(&Output.stderr)
    );
    String::from_utf8(Output.stdout).unwrap()
}
async fn Open(Root: &Path, Endpoint: &str) -> Arc<Host> {
    let Config: HostConfig = serde_json::from_value(json!({
        "DataDir": Root.join("data"),
        "Workspaces": {"work": Root.join("repo"), "plain": Root.join("plain"), "linked": Root.join("linked")},
        "ReadDescription": "Read text",
        "Execution": {"Driver":"Bubblewrap","Launcher":Executable("/usr/bin/bwrap"),"Programs":{"bash":Executable("/usr/bin/bash")},"Description":"Execute approved commands","TimeoutSeconds":10,"OutputLimitBytes":8192},
        "Worktrees": {"Git": Executable("/usr/bin/git"), "MaxPerWorkspace": 3}
    }))
    .unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    if Host.Configs("Recipes").await.unwrap().is_empty() {
        for (Kind, Body) in [
            (
                "Instances",
                json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":4,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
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
    Host
}
async fn Create(Host: &Host, Workspace: &str, Name: Option<&str>) -> Result<SessionView, String> {
    Host.CreateSession(
        &Caller::LocalOwner,
        SessionCreate {
            Anonymous: None,
            ApprovalMode: None,
            Worktree: Some(SessionWorktreeRequest {
                Name: Name.map(Into::into),
            }),
            Model: None,
            Controls: None,
            Recipe: VersionRef {
                Id: "Agent".into(),
                Revision: 1,
            }
            .into(),
            WorkspaceId: Workspace.into(),
        },
    )
    .await
    .map_err(|Error| Error.Code)
}
/// Runs a Read of `path` in the Session and returns the tool result.
async fn Read(Host: &Arc<Host>, Session: &str, Path: &str) -> Value {
    let Input = json!({"Name":"Read","Arguments":{"Path":Path}}).to_string();
    let Run = Host
        .StartRun(
            &Caller::LocalOwner,
            Session,
            &Digest(Input.as_bytes())[..16],
            RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Input,
                AttemptOf: None,
                Driven: None,
                Workflow: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if Host.Run(&Caller::LocalOwner, &Run.Id).await.unwrap().State == RunState::Completed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    Host.Events(&Caller::LocalOwner, Session, 0, 1000)
        .await
        .unwrap()
        .into_iter()
        .rev()
        .find(|Event| Event.Type == "Tool.Result")
        .unwrap()
        .Payload
}
async fn Remove(Host: &Host, Id: &str, Discard: bool) -> Result<WorktreeRemoval, (String, Value)> {
    Host.RemoveWorktree(
        &Caller::LocalOwner,
        Id,
        WorktreeRemoveRequest {
            DiscardChanges: Some(Discard),
        },
    )
    .await
    .map_err(|Error| (Error.Code.clone(), *Error.Params))
}

#[tokio::test]
async fn SessionsCreateAttachHoldListAndRemoveWorktrees() {
    let Dir = tempfile::tempdir().unwrap();
    let Root = Dir.path().canonicalize().unwrap();
    let Repo = Root.join("repo");
    std::fs::create_dir_all(&Repo).unwrap();
    std::fs::create_dir_all(Root.join("plain")).unwrap();
    std::fs::create_dir_all(Root.join("linked")).unwrap();
    std::fs::write(Root.join("linked/.git"), "gitdir: /nowhere\n").unwrap();
    Git(&Repo, &["init", "-q", "-b", "main"]);
    std::fs::write(Repo.join("a.txt"), "base\n").unwrap();
    Git(&Repo, &["add", "a.txt"]);
    Git(&Repo, &["commit", "-q", "-m", "init"]);
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Server = tokio::spawn(async move {
        axum::serve(
            Listener,
            Router::new().route("/v1/chat/completions", post(Chat)),
        )
        .await
        .unwrap();
    });
    let Host = Open(&Root, &Endpoint).await;

    // A new Session adds a worktree on its own branch.
    let First = Create(&Host, "work", Some("feature")).await.unwrap();
    let Worktree = First.Worktree.clone().unwrap();
    assert_eq!(Worktree.Name, "feature");
    assert_eq!(Worktree.Branch, "armillary/feature");
    let Path = Root.join("data/worktrees/work/feature");
    assert_eq!(
        Git(&Path, &["rev-parse", "--abbrev-ref", "HEAD"]).trim(),
        "armillary/feature"
    );
    // Its tools see the worktree, not the base.
    std::fs::write(Path.join("only.txt"), "worktree file\n").unwrap();
    let Result = Read(&Host, &First.Id, "only.txt").await;
    assert!(Result.to_string().contains("worktree file"), "{Result}");
    // An open Session holds it.
    assert_eq!(
        Create(&Host, "work", Some("feature")).await.unwrap_err(),
        "Worktree.Busy"
    );
    let Listed = Host.Worktrees(&Caller::LocalOwner, "work").await.unwrap();
    assert_eq!(Listed.Items.len(), 1);
    assert_eq!(
        Listed.Items[0].SessionId.as_deref(),
        Some(First.Id.as_str())
    );
    assert_eq!(Listed.Items[0].State, WorktreeState::Ready);
    assert_eq!(
        Listed.Items[0].Changes,
        Some(WorktreeChanges {
            Files: 1,
            Commits: 0
        })
    );
    assert_eq!(
        Remove(&Host, &Worktree.Id, true).await.unwrap_err().0,
        "Worktree.Busy"
    );

    // A closed Session releases it; a new Session resumes the kept worktree.
    Host.Lifecycle(&Caller::LocalOwner, &First.Id, "close")
        .await
        .unwrap();
    let (Code, Params) = Remove(&Host, &Worktree.Id, false).await.unwrap_err();
    assert_eq!(Code, "Worktree.Changes");
    assert_eq!(Params["Files"], 1);
    let Second = Create(&Host, "work", Some("feature")).await.unwrap();
    assert_eq!(Second.Worktree.as_ref().unwrap().Id, Worktree.Id);
    let Result = Read(&Host, &Second.Id, "only.txt").await;
    assert!(Result.to_string().contains("worktree file"), "{Result}");
    Git(&Path, &["add", "only.txt"]);
    Git(&Path, &["commit", "-q", "-m", "work"]);
    Host.Lifecycle(&Caller::LocalOwner, &Second.Id, "close")
        .await
        .unwrap();
    let (Code, Params) = Remove(&Host, &Worktree.Id, false).await.unwrap_err();
    assert_eq!(
        (Code.as_str(), Params["Commits"].clone()),
        ("Worktree.Changes", json!(1))
    );
    // Discarding removes the directory and the branch and keeps the record.
    let Removal = Remove(&Host, &Worktree.Id, true).await.unwrap();
    assert_eq!(Removal.Worktree.State, WorktreeState::Removed);
    assert_eq!(
        Removal.Discarded,
        Some(WorktreeChanges {
            Files: 0,
            Commits: 1
        })
    );
    assert!(!Path.exists());
    assert!(
        Git(&Repo, &["branch", "--list", "armillary/feature"])
            .trim()
            .is_empty()
    );
    assert_eq!(
        Remove(&Host, &Worktree.Id, true).await.unwrap_err().0,
        "Worktree.State"
    );

    // The name is free again; a default name comes from the Session.
    let Third = Create(&Host, "work", Some("feature")).await.unwrap();
    assert_ne!(Third.Worktree.as_ref().unwrap().Id, Worktree.Id);
    let Fourth = Create(&Host, "work", None).await.unwrap();
    let Name = &Fourth.Worktree.as_ref().unwrap().Name;
    assert!(Name.starts_with("s-") && Name.len() == 10, "{Name}");
    // Work another branch reaches is not counted.
    Host.Lifecycle(&Caller::LocalOwner, &Fourth.Id, "close")
        .await
        .unwrap();
    let FourthPath = Root.join("data/worktrees/work").join(Name);
    std::fs::write(FourthPath.join("kept.txt"), "kept\n").unwrap();
    Git(&FourthPath, &["add", "kept.txt"]);
    Git(&FourthPath, &["commit", "-q", "-m", "kept"]);
    Git(&Repo, &["branch", "kept", &format!("armillary/{Name}")]);
    let Removal = Remove(&Host, &Fourth.Worktree.as_ref().unwrap().Id, false)
        .await
        .unwrap();
    assert_eq!(Removal.Discarded, None);
    assert!(!Git(&Repo, &["branch", "--list", "kept"]).trim().is_empty());

    // Refusals.
    Git(&Repo, &["branch", "armillary/taken"]);
    assert_eq!(
        Create(&Host, "work", Some("taken")).await.unwrap_err(),
        "Worktree.BranchExists"
    );
    assert_eq!(
        Create(&Host, "work", Some("Bad Name")).await.unwrap_err(),
        "Request.Invalid"
    );
    assert_eq!(
        Create(&Host, "plain", None).await.unwrap_err(),
        "Worktree.NotRepository"
    );
    assert_eq!(
        Create(&Host, "linked", None).await.unwrap_err(),
        "Worktree.UnsupportedRepository"
    );
    let Second = Create(&Host, "work", Some("second")).await.unwrap();
    Create(&Host, "work", Some("third")).await.unwrap();
    assert_eq!(
        Create(&Host, "work", Some("fourth")).await.unwrap_err(),
        "Worktree.Limit"
    );

    // A worktree the Host stopped creating is removed at the next start.
    let Pending = Root.join("data/worktrees/work/pending");
    let Record = Host
        .Store
        .BeginWorktree(
            &ArmillaryStore::NewWorktree {
                Id: "pending".into(),
                WorkspaceId: "work".into(),
                Name: "pending".into(),
                Path: Pending.display().to_string(),
                Branch: "armillary/pending".into(),
                BaseCommit: Git(&Repo, &["rev-parse", "HEAD"]).trim().into(),
                GitDir: Repo.join(".git").display().to_string(),
                GitDevice: {
                    use std::os::unix::fs::MetadataExt;
                    std::fs::metadata(Repo.join(".git")).unwrap().dev()
                },
                GitInode: {
                    use std::os::unix::fs::MetadataExt;
                    std::fs::metadata(Repo.join(".git")).unwrap().ino()
                },
            },
            16,
        )
        .await
        .unwrap();
    Git(
        &Repo,
        &["worktree", "add", "-q", "-b", &Record.Branch, &Record.Path],
    );
    // A removal the Host stopped is finished at the next start.
    Host.Lifecycle(&Caller::LocalOwner, &Second.Id, "close")
        .await
        .unwrap();
    let Interrupted = Second.Worktree.as_ref().unwrap().Id.clone();
    Host.Store.BeginWorktreeRemoval(&Interrupted).await.unwrap();
    Host.Stop().await;
    drop(Host);
    let Host = Open(&Root, &Endpoint).await;
    let Finished = Host.Store.Worktree(&Interrupted).await.unwrap();
    assert_eq!(Finished.State, WorktreeState::Removed);
    assert!(!Root.join("data/worktrees/work/second").exists());
    assert!(
        Git(&Repo, &["branch", "--list", "armillary/second"])
            .trim()
            .is_empty()
    );
    let Recovered = Host.Store.Worktree("pending").await.unwrap();
    assert_eq!(Recovered.State, WorktreeState::Failed);
    assert!(!Pending.exists());
    assert!(
        Git(&Repo, &["branch", "--list", "armillary/pending"])
            .trim()
            .is_empty()
    );
    // Open Sessions keep their worktrees across the restart.
    let Result = Read(&Host, &Third.Id, "a.txt").await;
    assert!(Result.to_string().contains("base"), "{Result}");
    Host.Stop().await;
    Server.abort();
}
