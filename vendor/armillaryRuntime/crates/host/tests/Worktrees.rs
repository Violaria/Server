//! Sessions that take a git worktree of their workspace as their directory.
#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::digest;
use ArmillaryHost::{Caller, Host, HostConfig};
use ArmillaryProtocol::*;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};

/// Calls the tool the last user message states, then answers.
async fn chat(Json(body): Json<Value>) -> impl IntoResponse {
    let messages = body["messages"].as_array().unwrap();
    let last = messages.last().unwrap();
    let delta = if last["role"] == "user" {
        let call: Value = serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
        json!({"tool_calls":[{"index":0,"id":"call","type":"function","function":{"name":call["name"],"arguments":call["arguments"].to_string()}}]})
    } else {
        json!({"content":"done"})
    };
    let finish = if last["role"] == "user" {
        "tool_calls"
    } else {
        "stop"
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}
fn executable(path: &str) -> Value {
    json!({"path":path,"sha256":digest(&std::fs::read(path).unwrap())})
}
fn git(directory: &Path, arguments: &[&str]) -> String {
    let output = std::process::Command::new("/usr/bin/git")
        .args(["-c", "user.name=t", "-c", "user.email=t@example.org"])
        .args(arguments)
        .current_dir(directory)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}
async fn open(root: &Path, endpoint: &str) -> Arc<Host> {
    let config: HostConfig = serde_json::from_value(json!({
        "dataDir": root.join("data"),
        "workspaces": {"work": root.join("repo"), "plain": root.join("plain"), "linked": root.join("linked")},
        "readDescription": "Read text",
        "execution": {"driver":"bubblewrap","launcher":executable("/usr/bin/bwrap"),"programs":{"bash":executable("/usr/bin/bash")},"description":"Execute approved commands","timeoutSeconds":10,"outputLimitBytes":8192},
        "worktrees": {"git": executable("/usr/bin/git"), "maxPerWorkspace": 3}
    }))
    .unwrap();
    let host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    if host.configs("recipes").await.unwrap().is_empty() {
        for (kind, body) in [
            (
                "instances",
                json!({"id":"local","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"g","maxConcurrency":4,"parameters":{"contextMeter":"utf8Estimate"}}),
            ),
            (
                "bindings",
                json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
            ),
            (
                "recipes",
                json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
            ),
        ] {
            if kind == "recipes" {
                crate::ModelRoutes::single(&host.store, "brain", 1).await;
            }
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, kind, 0, body)
                .await
                .unwrap();
        }
    }
    host
}
async fn create(host: &Host, workspace: &str, name: Option<&str>) -> Result<SessionView, String> {
    host.createSession(
        &Caller::LocalOwner,
        SessionCreate {
            anonymous: None,
            approvalMode: None,
            worktree: Some(SessionWorktreeRequest {
                name: name.map(Into::into),
            }),
            model: None,
            controls: None,
            recipe: VersionRef {
                id: "agent".into(),
                revision: 1,
            }
            .into(),
            workspaceId: workspace.into(),
        },
    )
    .await
    .map_err(|error| error.code)
}
/// Runs a Read of `path` in the Session and returns the tool result.
async fn read(host: &Arc<Host>, session: &str, path: &str) -> Value {
    let input = json!({"name":"Read","arguments":{"path":path}}).to_string();
    let run = host
        .startRun(
            &Caller::LocalOwner,
            session,
            &digest(input.as_bytes())[..16],
            RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                input,
                attemptOf: None,
                workflow: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if host.run(&Caller::LocalOwner, &run.id).await.unwrap().state == RunState::Completed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    host.events(&Caller::LocalOwner, session, 0, 1000)
        .await
        .unwrap()
        .into_iter()
        .rev()
        .find(|event| event.r#type == "tool.result")
        .unwrap()
        .payload
}
async fn remove(host: &Host, id: &str, discard: bool) -> Result<WorktreeRemoval, (String, Value)> {
    host.removeWorktree(
        &Caller::LocalOwner,
        id,
        WorktreeRemoveRequest {
            discardChanges: Some(discard),
        },
    )
    .await
    .map_err(|error| (error.code.clone(), *error.params))
}

#[tokio::test]
async fn sessionsCreateAttachHoldListAndRemoveWorktrees() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::create_dir_all(root.join("plain")).unwrap();
    std::fs::create_dir_all(root.join("linked")).unwrap();
    std::fs::write(root.join("linked/.git"), "gitdir: /nowhere\n").unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("a.txt"), "base\n").unwrap();
    git(&repo, &["add", "a.txt"]);
    git(&repo, &["commit", "-q", "-m", "init"]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route("/v1/chat/completions", post(chat)),
        )
        .await
        .unwrap();
    });
    let host = open(&root, &endpoint).await;

    // A new Session adds a worktree on its own branch.
    let first = create(&host, "work", Some("feature")).await.unwrap();
    let worktree = first.worktree.clone().unwrap();
    assert_eq!(worktree.name, "feature");
    assert_eq!(worktree.branch, "armillary/feature");
    let path = root.join("data/worktrees/work/feature");
    assert_eq!(
        git(&path, &["rev-parse", "--abbrev-ref", "HEAD"]).trim(),
        "armillary/feature"
    );
    // Its tools see the worktree, not the base.
    std::fs::write(path.join("only.txt"), "worktree file\n").unwrap();
    let result = read(&host, &first.id, "only.txt").await;
    assert!(result.to_string().contains("worktree file"), "{result}");
    // An open Session holds it.
    assert_eq!(
        create(&host, "work", Some("feature")).await.unwrap_err(),
        "worktree.busy"
    );
    let listed = host.worktrees(&Caller::LocalOwner, "work").await.unwrap();
    assert_eq!(listed.items.len(), 1);
    assert_eq!(
        listed.items[0].sessionId.as_deref(),
        Some(first.id.as_str())
    );
    assert_eq!(listed.items[0].state, WorktreeState::Ready);
    assert_eq!(
        listed.items[0].changes,
        Some(WorktreeChanges {
            files: 1,
            commits: 0
        })
    );
    assert_eq!(
        remove(&host, &worktree.id, true).await.unwrap_err().0,
        "worktree.busy"
    );

    // A closed Session releases it; a new Session resumes the kept worktree.
    host.lifecycle(&Caller::LocalOwner, &first.id, "close")
        .await
        .unwrap();
    let (code, params) = remove(&host, &worktree.id, false).await.unwrap_err();
    assert_eq!(code, "worktree.changes");
    assert_eq!(params["files"], 1);
    let second = create(&host, "work", Some("feature")).await.unwrap();
    assert_eq!(second.worktree.as_ref().unwrap().id, worktree.id);
    let result = read(&host, &second.id, "only.txt").await;
    assert!(result.to_string().contains("worktree file"), "{result}");
    git(&path, &["add", "only.txt"]);
    git(&path, &["commit", "-q", "-m", "work"]);
    host.lifecycle(&Caller::LocalOwner, &second.id, "close")
        .await
        .unwrap();
    let (code, params) = remove(&host, &worktree.id, false).await.unwrap_err();
    assert_eq!(
        (code.as_str(), params["commits"].clone()),
        ("worktree.changes", json!(1))
    );
    // Discarding removes the directory and the branch and keeps the record.
    let removal = remove(&host, &worktree.id, true).await.unwrap();
    assert_eq!(removal.worktree.state, WorktreeState::Removed);
    assert_eq!(
        removal.discarded,
        Some(WorktreeChanges {
            files: 0,
            commits: 1
        })
    );
    assert!(!path.exists());
    assert!(
        git(&repo, &["branch", "--list", "armillary/feature"])
            .trim()
            .is_empty()
    );
    assert_eq!(
        remove(&host, &worktree.id, true).await.unwrap_err().0,
        "worktree.state"
    );

    // The name is free again; a default name comes from the Session.
    let third = create(&host, "work", Some("feature")).await.unwrap();
    assert_ne!(third.worktree.as_ref().unwrap().id, worktree.id);
    let fourth = create(&host, "work", None).await.unwrap();
    let name = &fourth.worktree.as_ref().unwrap().name;
    assert!(name.starts_with("s-") && name.len() == 10, "{name}");
    // Work another branch reaches is not counted.
    host.lifecycle(&Caller::LocalOwner, &fourth.id, "close")
        .await
        .unwrap();
    let fourthPath = root.join("data/worktrees/work").join(name);
    std::fs::write(fourthPath.join("kept.txt"), "kept\n").unwrap();
    git(&fourthPath, &["add", "kept.txt"]);
    git(&fourthPath, &["commit", "-q", "-m", "kept"]);
    git(&repo, &["branch", "kept", &format!("armillary/{name}")]);
    let removal = remove(&host, &fourth.worktree.as_ref().unwrap().id, false)
        .await
        .unwrap();
    assert_eq!(removal.discarded, None);
    assert!(!git(&repo, &["branch", "--list", "kept"]).trim().is_empty());

    // Refusals.
    git(&repo, &["branch", "armillary/taken"]);
    assert_eq!(
        create(&host, "work", Some("taken")).await.unwrap_err(),
        "worktree.branchExists"
    );
    assert_eq!(
        create(&host, "work", Some("Bad Name")).await.unwrap_err(),
        "request.invalid"
    );
    assert_eq!(
        create(&host, "plain", None).await.unwrap_err(),
        "worktree.notRepository"
    );
    assert_eq!(
        create(&host, "linked", None).await.unwrap_err(),
        "worktree.unsupportedRepository"
    );
    let second = create(&host, "work", Some("second")).await.unwrap();
    create(&host, "work", Some("third")).await.unwrap();
    assert_eq!(
        create(&host, "work", Some("fourth")).await.unwrap_err(),
        "worktree.limit"
    );

    // A worktree the Host stopped creating is removed at the next start.
    let pending = root.join("data/worktrees/work/pending");
    let record = host
        .store
        .beginWorktree(
            &ArmillaryStore::NewWorktree {
                id: "pending".into(),
                workspaceId: "work".into(),
                name: "pending".into(),
                path: pending.display().to_string(),
                branch: "armillary/pending".into(),
                baseCommit: git(&repo, &["rev-parse", "HEAD"]).trim().into(),
                gitDir: repo.join(".git").display().to_string(),
                gitDevice: {
                    use std::os::unix::fs::MetadataExt;
                    std::fs::metadata(repo.join(".git")).unwrap().dev()
                },
                gitInode: {
                    use std::os::unix::fs::MetadataExt;
                    std::fs::metadata(repo.join(".git")).unwrap().ino()
                },
            },
            16,
        )
        .await
        .unwrap();
    git(
        &repo,
        &["worktree", "add", "-q", "-b", &record.branch, &record.path],
    );
    // A removal the Host stopped is finished at the next start.
    host.lifecycle(&Caller::LocalOwner, &second.id, "close")
        .await
        .unwrap();
    let interrupted = second.worktree.as_ref().unwrap().id.clone();
    host.store.beginWorktreeRemoval(&interrupted).await.unwrap();
    host.stop().await;
    drop(host);
    let host = open(&root, &endpoint).await;
    let finished = host.store.worktree(&interrupted).await.unwrap();
    assert_eq!(finished.state, WorktreeState::Removed);
    assert!(!root.join("data/worktrees/work/second").exists());
    assert!(
        git(&repo, &["branch", "--list", "armillary/second"])
            .trim()
            .is_empty()
    );
    let recovered = host.store.worktree("pending").await.unwrap();
    assert_eq!(recovered.state, WorktreeState::Failed);
    assert!(!pending.exists());
    assert!(
        git(&repo, &["branch", "--list", "armillary/pending"])
            .trim()
            .is_empty()
    );
    // Open Sessions keep their worktrees across the restart.
    let result = read(&host, &third.id, "a.txt").await;
    assert!(result.to_string().contains("base"), "{result}");
    host.stop().await;
    server.abort();
}
