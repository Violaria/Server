use super::*;
use crate::Execution::{Execution, ExecutionConfig};
use crate::Workspace;
use ArmillaryCore::{Control, Digest, SessionContext};
use ArmillaryProtocol::ToolCall;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

fn Executable(Path: &str) -> Executable {
    Executable {
        Path: Path.into(),
        Sha256: Digest(&std::fs::read(Path).unwrap()),
    }
}
fn HostGit(Directory: &Path, Arguments: &[&str]) -> String {
    let Output = std::process::Command::new("/usr/bin/git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.org",
            "-c",
            "core.hooksPath=/dev/null",
        ])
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
struct Repository {
    Base: tempfile::TempDir,
    Root: tempfile::TempDir,
    Outside: tempfile::TempDir,
}
/// A repository with one commit, and a checkout hook and a smudge filter that try
/// to write beside the repository and inside it.
fn Repository() -> Repository {
    let Repository = Repository {
        Base: tempfile::tempdir().unwrap(),
        Root: tempfile::tempdir().unwrap(),
        Outside: tempfile::tempdir().unwrap(),
    };
    let Base = Repository.Base.path();
    HostGit(Base, &["init", "-q", "-b", "main"]);
    std::fs::write(Base.join("a.txt"), "a\n").unwrap();
    HostGit(Base, &["add", "a.txt"]);
    HostGit(Base, &["commit", "-q", "-m", "init"]);
    std::fs::write(Base.join(".gitattributes"), "*.txt filter=probe\n").unwrap();
    HostGit(Base, &["add", ".gitattributes"]);
    HostGit(Base, &["commit", "-q", "-m", "attributes"]);
    HostGit(
        Base,
        &[
            "config",
            "filter.probe.smudge",
            &format!(
                "touch {}/smudge-escaped; touch {}/smudge-ran; cat",
                Repository.Outside.path().display(),
                Base.display()
            ),
        ],
    );
    let Hook = Base.join(".git/hooks/post-checkout");
    std::fs::write(
        &Hook,
        format!(
            "#!/bin/sh\ntouch {}/escaped\ntouch {}/hook-ran\nexit 0\n",
            Repository.Outside.path().display(),
            Base.display()
        ),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&Hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    Repository
}
fn WorktreeGit() -> WorktreeGit {
    WorktreeGit::New(Executable("/usr/bin/bwrap"), Executable("/usr/bin/git")).unwrap()
}
fn Canonical(Path: &Path) -> PathBuf {
    Path.canonicalize().unwrap()
}

#[tokio::test]
async fn SandboxedGitAddsInspectsAndRemovesAWorktreeWithoutRunningHooksOnTheHost() {
    let Repository = Repository();
    let (Base, Root) = (
        Canonical(Repository.Base.path()),
        Canonical(Repository.Root.path()),
    );
    let Git = WorktreeGit();
    let Head = Git.Head(&Base).await.unwrap();
    assert_eq!(Head.len(), 40);
    assert!(!Git.HasBranch(&Base, "armillary/w").await.unwrap());
    let Path = Root.join("w");
    let Added = Git
        .Add(&Base, &Root, &Path, "armillary/w", &Head)
        .await
        .unwrap();
    assert_eq!(Added.AdminDirectory, Base.join(".git/worktrees/w"));
    assert!(Path.join("a.txt").exists());
    // The hook ran, but only inside the sandbox's bound directories.
    assert!(Base.join("hook-ran").exists());
    assert!(!Repository.Outside.path().join("escaped").exists());
    std::fs::remove_file(Base.join("hook-ran")).unwrap();
    // So did the repository's smudge filter.
    assert!(Base.join("smudge-ran").exists());
    assert!(!Repository.Outside.path().join("smudge-escaped").exists());
    std::fs::remove_file(Base.join("smudge-ran")).unwrap();
    assert_eq!(
        Git.Changes(&Base, &Root, &Path, &Added.AdminDirectory, "armillary/w")
            .await,
        Some(WorktreeChanges {
            Files: 0,
            Commits: 0
        })
    );
    std::fs::write(Path.join("new.txt"), "n\n").unwrap();
    assert_eq!(
        Git.Changes(&Base, &Root, &Path, &Added.AdminDirectory, "armillary/w")
            .await,
        Some(WorktreeChanges {
            Files: 1,
            Commits: 0
        })
    );
    HostGit(&Path, &["add", "new.txt"]);
    HostGit(&Path, &["commit", "-q", "-m", "work"]);
    assert_eq!(
        Git.Changes(&Base, &Root, &Path, &Added.AdminDirectory, "armillary/w")
            .await,
        Some(WorktreeChanges {
            Files: 0,
            Commits: 1
        })
    );
    // Work that another local branch reaches is not counted as unmerged.
    HostGit(&Base, &["branch", "kept", "armillary/w"]);
    assert_eq!(
        Git.Changes(&Base, &Root, &Path, &Added.AdminDirectory, "armillary/w")
            .await,
        Some(WorktreeChanges {
            Files: 0,
            Commits: 0
        })
    );
    Git.Remove(&Base, &Root, &Path, "armillary/w")
        .await
        .unwrap();
    assert!(!Path.exists());
    assert!(!Git.HasBranch(&Base, "armillary/w").await.unwrap());
    assert!(Git.HasBranch(&Base, "kept").await.unwrap());
    // A worktree whose directory is already gone is pruned and its branch deleted.
    let Again = Git
        .Add(&Base, &Root, &Path, "armillary/w", &Head)
        .await
        .unwrap();
    std::fs::remove_dir_all(&Path).unwrap();
    assert_eq!(
        Git.Changes(&Base, &Root, &Path, &Again.AdminDirectory, "armillary/w")
            .await,
        None
    );
    Git.Remove(&Base, &Root, &Path, "armillary/w")
        .await
        .unwrap();
    assert!(!Git.HasBranch(&Base, "armillary/w").await.unwrap());
    assert!(!Base.join(".git/worktrees/w").exists());
}

#[tokio::test]
async fn ARepositoryWithoutCommitsCannotStartAWorktree() {
    let Base = tempfile::tempdir().unwrap();
    HostGit(Base.path(), &["init", "-q"]);
    let Error = WorktreeGit()
        .Head(&Canonical(Base.path()))
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Worktree.NotRepository");
}

fn Context() -> SessionContext {
    SessionContext{ModelTools: Default::default(), GatewaySelection: None, ModelControls: None,
SessionId:"s".into(),RunId:"r".into(),WorkspaceId:"work".into(),WorktreeId:Some("w".into()),Control:Arc::new(Control::default()),Snapshot:serde_json::from_value(json!({
 "Recipe":{"Id":"r","Revision":1,"ModelBinding":{"Id":"b","Revision":1},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Exec"],"RequireApproval":["Exec"]},"Budget":{"MaxTurns":3,"MaxOutputTokens":1024,"TimeoutSeconds":20}},
 "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i","Revision":1},"ProviderModel":"Fixture","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{}},
 "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},"Prompts":{},"ToolDefinitions":[]
 })).unwrap()}
}
async fn Exec(Execution: &Execution, Workspace: &Workspace, Script: &str) -> serde_json::Value {
    let Call = ToolCall {
        Id: "cmd".into(),
        Name: "Exec".into(),
        Arguments: json!({"Program":"bash","Arguments":["-c",Script]}),
    };
    let Preview = Execution.Prepare(Workspace, "work", &Call).unwrap();
    let Result = Execution
        .Invoke(Workspace, &Context(), &Call, &Preview)
        .await
        .unwrap();
    json!({"IsError": Result.IsError, "Content": Result.Content})
}

#[tokio::test]
async fn AWorktreeSessionCommitsInsideTheSandboxThroughTheVerifiedGitDirectory() {
    let Repository = Repository();
    let (Base, Root) = (
        Canonical(Repository.Base.path()),
        Canonical(Repository.Root.path()),
    );
    let Git = WorktreeGit();
    let Head = Git.Head(&Base).await.unwrap();
    let Path = Root.join("w");
    Git.Add(&Base, &Root, &Path, "armillary/w", &Head)
        .await
        .unwrap();
    let Identity = Workspace::Open(&Path).unwrap().Identity().unwrap();
    let Directory = GitDirectory::Identify(&Base).unwrap();
    let Workspace = Workspace::OpenWorktree(&Path, Identity, Directory.clone()).unwrap();
    let Execution = Execution::New(
        ExecutionConfig {
            Driver: "Bubblewrap".into(),
            Launcher: Executable("/usr/bin/bwrap"),
            Programs: BTreeMap::from([("bash".into(), Executable("/usr/bin/bash"))]),
            Description: "Execute approved commands".into(),
            TimeoutSeconds: 20,
            OutputLimitBytes: 8192,
        },
        &Default::default(),
    )
    .unwrap();
    let Result = Exec(
        &Execution,
        &Workspace,
        "echo x > x.txt && git add x.txt && git -c user.name=m -c user.email=m@x -c core.hooksPath=/dev/null commit -q -m x && git rev-parse --abbrev-ref HEAD && ls /proc/self/fd | wc -l",
    )
    .await;
    assert_eq!(Result["IsError"], false, "{Result}");
    assert_eq!(
        Result["Content"]["Stdout"].as_str().unwrap().lines().next(),
        Some("armillary/w")
    );
    assert_eq!(
        HostGit(&Base, &["log", "-1", "--format=%s", "armillary/w"]).trim(),
        "x"
    );
    // Replacing the base git directory with a link stops the Session's commands.
    std::fs::rename(Base.join(".git"), Base.join(".git-real")).unwrap();
    std::os::unix::fs::symlink(Repository.Outside.path(), Base.join(".git")).unwrap();
    let Refused = Exec(&Execution, &Workspace, "true").await;
    assert_eq!(Refused["IsError"], true);
    assert!(
        Refused.to_string().contains("Worktree.Missing"),
        "{Refused}"
    );
    std::fs::remove_file(Base.join(".git")).unwrap();
    // Another directory in its place is refused as well.
    std::fs::create_dir(Base.join(".git")).unwrap();
    assert_eq!(Directory.Open().unwrap_err().Code, "Worktree.Missing");
    std::fs::remove_dir(Base.join(".git")).unwrap();
    std::fs::rename(Base.join(".git-real"), Base.join(".git")).unwrap();
    assert!(Directory.Open().is_ok());
    // A replaced worktree directory is not opened as the Session's directory.
    std::fs::rename(&Path, Root.join("moved")).unwrap();
    std::fs::create_dir(&Path).unwrap();
    assert_eq!(
        Workspace::OpenWorktree(&Path, Identity, Directory)
            .err()
            .map(|Error| Error.Code),
        Some("Worktree.Missing".into())
    );
}

#[test]
fn StatusEntriesCountRenamesOnce() {
    assert_eq!(StatusEntries(""), 0);
    assert_eq!(StatusEntries("?? a\0R  new\0old\0 M b\0"), 3);
}
