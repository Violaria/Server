use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::sync::{Arc, Barrier};

fn write(version: &str, content: &str) -> ToolCall {
    ToolCall {
        id: "write".into(),
        name: "Write".into(),
        arguments: json!({"path":"file.txt","expectedVersion":version,"content":content}),
    }
}
fn edit(version: &str, old: &str, new: &str, all: bool) -> ToolCall {
    ToolCall {
        id: "edit".into(),
        name: "Edit".into(),
        arguments: json!({"path":"file.txt","expectedVersion":version,"oldText":old,"newText":new,"replaceAll":all}),
    }
}
fn apply(workspace: &Workspace, call: &ToolCall) -> FileChangeReceipt {
    let preview = workspace.prepareFile(call).unwrap();
    workspace
        .applyFile(call, &preview, &Control::default())
        .unwrap()
}
fn version(workspace: &Workspace) -> String {
    workspace.inspectFile("file.txt").unwrap()["version"]
        .as_str()
        .unwrap()
        .into()
}

#[test]
fn createEditConflictAndUnchangedPreserveBytesAndModes() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    assert_eq!(version(&workspace), "missing");
    let created = apply(&workspace, &write("missing", "你好 e\u{301}\nold\n"));
    assert_eq!(created.preview.FileChangeDetails().unwrap().operation, "create");
    assert_eq!(
        std::fs::metadata(dir.path().join("file.txt"))
            .unwrap()
            .mode()
            & 0o777,
        0o600
    );
    std::fs::set_permissions(
        dir.path().join("file.txt"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    let previous = version(&workspace);
    let edited = apply(&workspace, &edit(&previous, "old", "new", false));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("file.txt")).unwrap(),
        "你好 e\u{301}\nnew\n"
    );
    assert_eq!(
        std::fs::metadata(dir.path().join("file.txt"))
            .unwrap()
            .mode()
            & 0o777,
        0o640
    );
    assert_eq!(
        workspace
            .prepareFile(&edit(&previous, "new", "bad", false))
            .unwrap_err()
            .code,
        "file.conflict"
    );
    let unchanged = apply(&workspace, &edit(&edited.afterVersion, "new", "new", false));
    assert_eq!(unchanged.outcome, "unchanged");
    assert_eq!(unchanged.afterVersion, edited.afterVersion);
    assert!(unchanged.preview.FileChangeDetails().unwrap().diff.is_empty());
}

#[test]
fn approvalDelayDetectsContentAndSameContentInodeReplacement() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("file.txt"), "old").unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let call = write(&version(&workspace), "approved");
    let preview = workspace.prepareFile(&call).unwrap();
    std::fs::write(dir.path().join("file.txt"), "external").unwrap();
    assert!(
        matches!(workspace.applyFile(&call,&preview,&Control::default()),Err(MutationError::Known(error)) if error.code=="file.conflict")
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("file.txt")).unwrap(),
        "external"
    );
    let call = write(&version(&workspace), "new");
    let preview = workspace.prepareFile(&call).unwrap();
    std::fs::write(dir.path().join("replacement"), "external").unwrap();
    std::fs::rename(dir.path().join("replacement"), dir.path().join("file.txt")).unwrap();
    assert!(
        matches!(workspace.applyFile(&call,&preview,&Control::default()),Err(MutationError::Known(error)) if error.code=="file.conflict")
    );
}

#[test]
fn pathLinksSpecialFilesAndMetadataFailBeforeMutation() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    std::fs::write(outside.path().join("secret"), "untouched").unwrap();
    symlink(outside.path(), dir.path().join("escape")).unwrap();
    symlink(outside.path().join("secret"), dir.path().join("link")).unwrap();
    std::fs::hard_link(outside.path().join("secret"), dir.path().join("hard")).unwrap();
    std::fs::create_dir(dir.path().join("directory")).unwrap();
    assert!(
        std::process::Command::new("mkfifo")
            .arg(dir.path().join("pipe"))
            .status()
            .unwrap()
            .success()
    );
    for path in [
        "../secret",
        "/etc/passwd",
        "escape/secret",
        "link",
        "hard",
        "directory",
        "pipe",
        "./file.txt",
        "nested/../file.txt",
    ] {
        assert!(workspace.inspectFile(path).is_err(), "{path}");
    }
    std::fs::write(dir.path().join("file.txt"), "original").unwrap();
    rustix::fs::setxattr(
        dir.path().join("file.txt"),
        "user.armillary",
        b"metadata",
        rustix::fs::XattrFlags::empty(),
    )
    .unwrap();
    assert_eq!(
        workspace
            .prepareFile(&write(&version(&workspace), "lost metadata"))
            .unwrap_err()
            .code,
        "file.metadataUnsupported"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("file.txt")).unwrap(),
        "original"
    );
    assert_eq!(
        std::fs::read_to_string(outside.path().join("secret")).unwrap(),
        "untouched"
    );
}

#[test]
fn boundedExactReplacementDoesNotAllocateUnboundedExpansion() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    std::fs::write(dir.path().join("file.txt"), "aa").unwrap();
    let secondVersion = version(&workspace);
    assert_eq!(
        workspace
            .prepareFile(&edit(&secondVersion, "a", "b", false))
            .unwrap_err()
            .code,
        "file.match"
    );
    assert_eq!(
        workspace
            .prepareFile(&edit(&secondVersion, "missing", "b", false))
            .unwrap_err()
            .code,
        "file.match"
    );
    assert_eq!(
        workspace
            .prepareFile(&edit(
                &secondVersion,
                "a",
                &"b".repeat(MAX_FILE_BYTES),
                true
            ))
            .unwrap_err()
            .code,
        "file.limit"
    );
    assert_eq!(
        apply(&workspace, &edit(&secondVersion, "a", "b", true)).outcome,
        "applied"
    );
    assert_eq!(workspace.inspectFile("file.txt").unwrap()["text"], "bb");
    assert_eq!(
        workspace
            .prepareFile(&write(&version(&workspace), "binary\0"))
            .unwrap_err()
            .code,
        "file.notText"
    );
    std::fs::write(dir.path().join("file.txt"), vec![b'a'; MAX_FILE_BYTES + 1]).unwrap();
    assert_eq!(
        workspace.inspectFile("file.txt").unwrap_err().code,
        "file.limit"
    );
    std::fs::write(dir.path().join("file.txt"), [0xff]).unwrap();
    assert_eq!(
        workspace.inspectFile("file.txt").unwrap_err().code,
        "file.notText"
    );
}

#[test]
fn independentWorkspacesCoordinateByDirectoryInode() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("file.txt"), "before").unwrap();
    let gate = Arc::new(Barrier::new(2));
    let handles: Vec<_> = ["one", "two"]
        .into_iter()
        .map(|text| {
            let workspace = Workspace::open(dir.path()).unwrap();
            let call = write(&version(&workspace), text);
            let preview = workspace.prepareFile(&call).unwrap();
            let gate = gate.clone();
            std::thread::spawn(move || {
                gate.wait();
                workspace.applyFile(&call, &preview, &Control::default())
            })
        })
        .collect();
    let outcomes: Vec<_> = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect();
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    assert!(outcomes.iter().any(|outcome|matches!(outcome,Err(MutationError::Known(error)) if ["file.busy","file.conflict"].contains(&error.code.as_str()))));
    assert!(
        ["one", "two"].contains(
            &std::fs::read_to_string(dir.path().join("file.txt"))
                .unwrap()
                .as_str()
        )
    );
}

#[test]
fn missingIsNotOverwriteAndCancelOrTamperLeavesNoStaging() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let call = write("missing", "new");
    let preview = workspace.prepareFile(&call).unwrap();
    let control = Control::default();
    control.cancel.cancel();
    assert!(
        matches!(workspace.applyFile(&call,&preview,&control),Err(MutationError::Known(error)) if error.code=="run.cancelled")
    );
    let mut bad = preview.clone();
    bad.FileChangeDetailsMut().unwrap().diff.push_str("tamper");
    assert!(
        matches!(workspace.applyFile(&call,&bad,&Control::default()),Err(MutationError::Known(error)) if error.code=="tool.invalidPreview")
    );
    std::fs::write(dir.path().join("file.txt"), "external").unwrap();
    assert!(
        matches!(workspace.applyFile(&call,&preview,&Control::default()),Err(MutationError::Known(error)) if error.code=="file.conflict")
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn failureAfterRenameIsUnknownEvenThoughContentChanged() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let call = write("missing", "committed");
    let preview = workspace.prepareFile(&call).unwrap();
    let error = workspace
        .applyFileInner(&call, &preview, &Control::default(), || {
            Err(Fault::new("fixture.afterRename", "Lost acknowledgement"))
        })
        .unwrap_err();
    assert!(matches!(error, MutationError::Unknown(_)));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("file.txt")).unwrap(),
        "committed"
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn unifiedDiffKeepsUnicodeContextAndFinalNewlineInformation() {
    assert_eq!(
        unifiedDiff("x", "a\nold\nz\n", "a\n新\nz\n", true),
        "--- a/x\n+++ b/x\n@@ -1,3 +1,3 @@\n a\n-old\n+新\n z\n"
    );
    assert_eq!(
        unifiedDiff("x", "x", "x\n", true),
        "--- a/x\n+++ b/x\n@@ -1,1 +1,1 @@\n-x\n\\ No newline at end of file\n+x\n"
    );
    assert_eq!(
        unifiedDiff("x", "", "hi\n", false),
        "--- /dev/null\n+++ b/x\n@@ -0,0 +1,1 @@\n+hi\n"
    );
}

#[test]
fn preserveAccessAclAndDoNotInheritExtraGrantsOnReplacement() {
    let dir = tempfile::tempdir().unwrap();
    let directory = File::open(dir.path()).unwrap();
    let mut acl = 2u32.to_le_bytes().to_vec();
    for (tag, permissions, id) in [
        (1u16, 7u16, u32::MAX),
        (2, 4, rustix::process::geteuid().as_raw() + 1),
        (4, 5, u32::MAX),
        (16, 5, u32::MAX),
        (32, 0, u32::MAX),
    ] {
        acl.extend(tag.to_le_bytes());
        acl.extend(permissions.to_le_bytes());
        acl.extend(id.to_le_bytes());
    }
    rustix::fs::fsetxattr(
        &directory,
        "system.posix_acl_default",
        &acl,
        rustix::fs::XattrFlags::empty(),
    )
    .unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    apply(&workspace, &write("missing", "before"));
    let file = File::open(dir.path().join("file.txt")).unwrap();
    let before = accessAcl(&file).unwrap().unwrap();
    let oldMode = file.metadata().unwrap().mode();
    apply(
        &workspace,
        &edit(&version(&workspace), "before", "after", false),
    );
    let file = File::open(dir.path().join("file.txt")).unwrap();
    assert_eq!(accessAcl(&file).unwrap(), Some(before));
    assert_eq!(file.metadata().unwrap().mode(), oldMode);
    rustix::fs::fremovexattr(&file, "system.posix_acl_access").unwrap();
    std::fs::set_permissions(
        dir.path().join("file.txt"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    apply(
        &workspace,
        &edit(&version(&workspace), "after", "final", false),
    );
    let file = File::open(dir.path().join("file.txt")).unwrap();
    assert!(accessAcl(&file).unwrap().is_none());
    assert_eq!(file.metadata().unwrap().mode() & 0o777, 0o640);
}

#[test]
fn mutationsWithoutTheirTextAreRejectedInsteadOfWritingEmptyContent() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = Workspace::open(dir.path()).unwrap();
    let mut incomplete = write("missing", "unused");
    incomplete
        .arguments
        .as_object_mut()
        .unwrap()
        .remove("content");
    assert_eq!(
        workspace.prepareFile(&incomplete).unwrap_err().code,
        "tool.invalidArguments"
    );
    let mut pathless = write("missing", "text");
    pathless.arguments.as_object_mut().unwrap().remove("path");
    assert_eq!(
        workspace.prepareFile(&pathless).unwrap_err().code,
        "tool.invalidArguments"
    );
    apply(&workspace, &write("missing", "old\n"));
    let mut edit = edit(&version(&workspace), "old", "new", false);
    edit.arguments.as_object_mut().unwrap().remove("newText");
    assert_eq!(
        workspace.prepareFile(&edit).unwrap_err().code,
        "tool.invalidArguments"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("file.txt")).unwrap(),
        "old\n"
    );
}
