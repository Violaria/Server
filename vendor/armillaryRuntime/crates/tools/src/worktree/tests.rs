use super::*;
use crate::Workspace;
use crate::execution::{Execution, ExecutionConfig};
use armillaryCore::{Control, SessionContext, digest};
use armillaryProtocol::ToolCall;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

fn executable(path: &str) -> Executable {
    Executable {
        path: path.into(),
        sha256: digest(&std::fs::read(path).unwrap()),
    }
}
fn hostGit(directory: &Path, arguments: &[&str]) -> String {
    let output = std::process::Command::new("/usr/bin/git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.org",
            "-c",
            "core.hooksPath=/dev/null",
        ])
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
struct Repository {
    base: tempfile::TempDir,
    root: tempfile::TempDir,
    outside: tempfile::TempDir,
}
/// A repository with one commit, and a checkout hook and a smudge filter that try
/// to write beside the repository and inside it.
fn repository() -> Repository {
    let repository = Repository {
        base: tempfile::tempdir().unwrap(),
        root: tempfile::tempdir().unwrap(),
        outside: tempfile::tempdir().unwrap(),
    };
    let base = repository.base.path();
    hostGit(base, &["init", "-q", "-b", "main"]);
    std::fs::write(base.join("a.txt"), "a\n").unwrap();
    hostGit(base, &["add", "a.txt"]);
    hostGit(base, &["commit", "-q", "-m", "init"]);
    std::fs::write(base.join(".gitattributes"), "*.txt filter=probe\n").unwrap();
    hostGit(base, &["add", ".gitattributes"]);
    hostGit(base, &["commit", "-q", "-m", "attributes"]);
    hostGit(
        base,
        &[
            "config",
            "filter.probe.smudge",
            &format!(
                "touch {}/smudge-escaped; touch {}/smudge-ran; cat",
                repository.outside.path().display(),
                base.display()
            ),
        ],
    );
    let hook = base.join(".git/hooks/post-checkout");
    std::fs::write(
        &hook,
        format!(
            "#!/bin/sh\ntouch {}/escaped\ntouch {}/hook-ran\nexit 0\n",
            repository.outside.path().display(),
            base.display()
        ),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    repository
}
fn worktreeGit() -> WorktreeGit {
    WorktreeGit::new(executable("/usr/bin/bwrap"), executable("/usr/bin/git")).unwrap()
}
fn canonical(path: &Path) -> PathBuf {
    path.canonicalize().unwrap()
}

#[tokio::test]
async fn sandboxedGitAddsInspectsAndRemovesAWorktreeWithoutRunningHooksOnTheHost() {
    let repository = repository();
    let (base, root) = (
        canonical(repository.base.path()),
        canonical(repository.root.path()),
    );
    let git = worktreeGit();
    let head = git.head(&base).await.unwrap();
    assert_eq!(head.len(), 40);
    assert!(!git.hasBranch(&base, "armillary/w").await.unwrap());
    let path = root.join("w");
    let added = git
        .add(&base, &root, &path, "armillary/w", &head)
        .await
        .unwrap();
    assert_eq!(added.adminDirectory, base.join(".git/worktrees/w"));
    assert!(path.join("a.txt").exists());
    // The hook ran, but only inside the sandbox's bound directories.
    assert!(base.join("hook-ran").exists());
    assert!(!repository.outside.path().join("escaped").exists());
    std::fs::remove_file(base.join("hook-ran")).unwrap();
    // So did the repository's smudge filter.
    assert!(base.join("smudge-ran").exists());
    assert!(!repository.outside.path().join("smudge-escaped").exists());
    std::fs::remove_file(base.join("smudge-ran")).unwrap();
    assert_eq!(
        git.changes(&base, &root, &path, &added.adminDirectory, "armillary/w")
            .await,
        Some(WorktreeChanges {
            files: 0,
            commits: 0
        })
    );
    std::fs::write(path.join("new.txt"), "n\n").unwrap();
    assert_eq!(
        git.changes(&base, &root, &path, &added.adminDirectory, "armillary/w")
            .await,
        Some(WorktreeChanges {
            files: 1,
            commits: 0
        })
    );
    hostGit(&path, &["add", "new.txt"]);
    hostGit(&path, &["commit", "-q", "-m", "work"]);
    assert_eq!(
        git.changes(&base, &root, &path, &added.adminDirectory, "armillary/w")
            .await,
        Some(WorktreeChanges {
            files: 0,
            commits: 1
        })
    );
    // Work that another local branch reaches is not counted as unmerged.
    hostGit(&base, &["branch", "kept", "armillary/w"]);
    assert_eq!(
        git.changes(&base, &root, &path, &added.adminDirectory, "armillary/w")
            .await,
        Some(WorktreeChanges {
            files: 0,
            commits: 0
        })
    );
    git.remove(&base, &root, &path, "armillary/w")
        .await
        .unwrap();
    assert!(!path.exists());
    assert!(!git.hasBranch(&base, "armillary/w").await.unwrap());
    assert!(git.hasBranch(&base, "kept").await.unwrap());
    // A worktree whose directory is already gone is pruned and its branch deleted.
    let again = git
        .add(&base, &root, &path, "armillary/w", &head)
        .await
        .unwrap();
    std::fs::remove_dir_all(&path).unwrap();
    assert_eq!(
        git.changes(&base, &root, &path, &again.adminDirectory, "armillary/w")
            .await,
        None
    );
    git.remove(&base, &root, &path, "armillary/w")
        .await
        .unwrap();
    assert!(!git.hasBranch(&base, "armillary/w").await.unwrap());
    assert!(!base.join(".git/worktrees/w").exists());
}

#[tokio::test]
async fn aRepositoryWithoutCommitsCannotStartAWorktree() {
    let base = tempfile::tempdir().unwrap();
    hostGit(base.path(), &["init", "-q"]);
    let error = worktreeGit()
        .head(&canonical(base.path()))
        .await
        .unwrap_err();
    assert_eq!(error.code, "worktree.notRepository");
}

fn context() -> SessionContext {
    SessionContext{modelTools: Default::default(), gatewaySelection: None, modelControls: None,
sessionId:"s".into(),runId:"r".into(),workspaceId:"work".into(),worktreeId:Some("w".into()),control:Arc::new(Control::default()),snapshot:serde_json::from_value(json!({
 "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Exec"],"requireApproval":["Exec"]},"budget":{"maxTurns":3,"maxOutputTokens":1024,"timeoutSeconds":20}},
 "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"fixture","contextTokens":8192,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{}},
 "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},"prompts":{},"toolDefinitions":[]
 })).unwrap()}
}
async fn exec(execution: &Execution, workspace: &Workspace, script: &str) -> serde_json::Value {
    let call = ToolCall {
        id: "cmd".into(),
        name: "Exec".into(),
        arguments: json!({"program":"bash","arguments":["-c",script]}),
    };
    let preview = execution.prepare(workspace, "work", &call).unwrap();
    let result = execution
        .invoke(workspace, &context(), &call, &preview)
        .await
        .unwrap();
    json!({"isError": result.isError, "content": result.content})
}

#[tokio::test]
async fn aWorktreeSessionCommitsInsideTheSandboxThroughTheVerifiedGitDirectory() {
    let repository = repository();
    let (base, root) = (
        canonical(repository.base.path()),
        canonical(repository.root.path()),
    );
    let git = worktreeGit();
    let head = git.head(&base).await.unwrap();
    let path = root.join("w");
    git.add(&base, &root, &path, "armillary/w", &head)
        .await
        .unwrap();
    let identity = Workspace::open(&path).unwrap().identity().unwrap();
    let directory = GitDirectory::identify(&base).unwrap();
    let workspace = Workspace::openWorktree(&path, identity, directory.clone()).unwrap();
    let execution = Execution::new(
        ExecutionConfig {
            driver: "bubblewrap".into(),
            launcher: executable("/usr/bin/bwrap"),
            programs: BTreeMap::from([("bash".into(), executable("/usr/bin/bash"))]),
            description: "Execute approved commands".into(),
            timeoutSeconds: 20,
            outputLimitBytes: 8192,
        },
        &Default::default(),
    )
    .unwrap();
    let result = exec(
        &execution,
        &workspace,
        "echo x > x.txt && git add x.txt && git -c user.name=m -c user.email=m@x -c core.hooksPath=/dev/null commit -q -m x && git rev-parse --abbrev-ref HEAD && ls /proc/self/fd | wc -l",
    )
    .await;
    assert_eq!(result["isError"], false, "{result}");
    assert_eq!(
        result["content"]["stdout"].as_str().unwrap().lines().next(),
        Some("armillary/w")
    );
    assert_eq!(
        hostGit(&base, &["log", "-1", "--format=%s", "armillary/w"]).trim(),
        "x"
    );
    // Replacing the base git directory with a link stops the Session's commands.
    std::fs::rename(base.join(".git"), base.join(".git-real")).unwrap();
    std::os::unix::fs::symlink(repository.outside.path(), base.join(".git")).unwrap();
    let refused = exec(&execution, &workspace, "true").await;
    assert_eq!(refused["isError"], true);
    assert!(
        refused.to_string().contains("worktree.missing"),
        "{refused}"
    );
    std::fs::remove_file(base.join(".git")).unwrap();
    // Another directory in its place is refused as well.
    std::fs::create_dir(base.join(".git")).unwrap();
    assert_eq!(directory.open().unwrap_err().code, "worktree.missing");
    std::fs::remove_dir(base.join(".git")).unwrap();
    std::fs::rename(base.join(".git-real"), base.join(".git")).unwrap();
    assert!(directory.open().is_ok());
    // A replaced worktree directory is not opened as the Session's directory.
    std::fs::rename(&path, root.join("moved")).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert_eq!(
        Workspace::openWorktree(&path, identity, directory)
            .err()
            .map(|error| error.code),
        Some("worktree.missing".into())
    );
}

#[test]
fn statusEntriesCountRenamesOnce() {
    assert_eq!(statusEntries(""), 0);
    assert_eq!(statusEntries("?? a\0R  new\0old\0 M b\0"), 3);
}
