use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::sync::{Arc, Barrier};

fn Write(Version: &str, Content: &str) -> ToolCall {
    ToolCall {
        Id: "write".into(),
        Name: "Write".into(),
        Arguments: json!({"Path":"file.txt","ExpectedVersion":Version,"Content":Content}),
    }
}
fn Edit(Version: &str, Old: &str, New: &str, All: bool) -> ToolCall {
    ToolCall {
        Id: "Edit".into(),
        Name: "Edit".into(),
        Arguments: json!({"Path":"file.txt","ExpectedVersion":Version,"OldText":Old,"NewText":New,"ReplaceAll":All}),
    }
}
fn Apply(Workspace: &Workspace, Call: &ToolCall) -> FileChangeReceipt {
    let Preview = Workspace.PrepareFile(Call).unwrap();
    Workspace
        .ApplyFile(Call, &Preview, &Control::default())
        .unwrap()
}
fn Version(Workspace: &Workspace) -> String {
    Workspace.InspectFile("file.txt").unwrap()["Version"]
        .as_str()
        .unwrap()
        .into()
}

#[test]
fn CreateEditConflictAndUnchangedPreserveBytesAndModes() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    assert_eq!(Version(&Workspace), "Missing");
    let Created = Apply(&Workspace, &Write("Missing", "你好 e\u{301}\nold\n"));
    assert_eq!(
        Created.Preview.FileChangeDetails().unwrap().Operation,
        "Create"
    );
    assert_eq!(
        std::fs::metadata(Dir.path().join("file.txt"))
            .unwrap()
            .mode()
            & 0o777,
        0o600
    );
    std::fs::set_permissions(
        Dir.path().join("file.txt"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    let Previous = Version(&Workspace);
    let Edited = Apply(&Workspace, &Edit(&Previous, "old", "new", false));
    assert_eq!(
        std::fs::read_to_string(Dir.path().join("file.txt")).unwrap(),
        "你好 e\u{301}\nnew\n"
    );
    assert_eq!(
        std::fs::metadata(Dir.path().join("file.txt"))
            .unwrap()
            .mode()
            & 0o777,
        0o640
    );
    assert_eq!(
        Workspace
            .PrepareFile(&Edit(&Previous, "new", "bad", false))
            .unwrap_err()
            .Code,
        "File.Conflict"
    );
    let Unchanged = Apply(&Workspace, &Edit(&Edited.AfterVersion, "new", "new", false));
    assert_eq!(Unchanged.Outcome, "Unchanged");
    assert_eq!(Unchanged.AfterVersion, Edited.AfterVersion);
    assert!(
        Unchanged
            .Preview
            .FileChangeDetails()
            .unwrap()
            .Diff
            .is_empty()
    );
}

#[test]
fn ApprovalDelayDetectsContentAndSameContentInodeReplacement() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(Dir.path().join("file.txt"), "old").unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Call = Write(&Version(&Workspace), "Approved");
    let Preview = Workspace.PrepareFile(&Call).unwrap();
    std::fs::write(Dir.path().join("file.txt"), "External").unwrap();
    assert!(
        matches!(Workspace.ApplyFile(&Call,&Preview,&Control::default()),Err(MutationError::Known(Error)) if Error.Code=="File.Conflict")
    );
    assert_eq!(
        std::fs::read_to_string(Dir.path().join("file.txt")).unwrap(),
        "External"
    );
    let Call = Write(&Version(&Workspace), "new");
    let Preview = Workspace.PrepareFile(&Call).unwrap();
    std::fs::write(Dir.path().join("replacement"), "External").unwrap();
    std::fs::rename(Dir.path().join("replacement"), Dir.path().join("file.txt")).unwrap();
    assert!(
        matches!(Workspace.ApplyFile(&Call,&Preview,&Control::default()),Err(MutationError::Known(Error)) if Error.Code=="File.Conflict")
    );
}

#[test]
fn PathLinksSpecialFilesAndMetadataFailBeforeMutation() {
    let Dir = tempfile::tempdir().unwrap();
    let Outside = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    std::fs::write(Outside.path().join("secret"), "untouched").unwrap();
    symlink(Outside.path(), Dir.path().join("escape")).unwrap();
    symlink(Outside.path().join("secret"), Dir.path().join("link")).unwrap();
    std::fs::hard_link(Outside.path().join("secret"), Dir.path().join("hard")).unwrap();
    std::fs::create_dir(Dir.path().join("directory")).unwrap();
    assert!(
        std::process::Command::new("mkfifo")
            .arg(Dir.path().join("pipe"))
            .status()
            .unwrap()
            .success()
    );
    for Path in [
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
        assert!(Workspace.InspectFile(Path).is_err(), "{Path}");
    }
    std::fs::write(Dir.path().join("file.txt"), "original").unwrap();
    rustix::fs::setxattr(
        Dir.path().join("file.txt"),
        "user.armillary",
        b"metadata",
        rustix::fs::XattrFlags::empty(),
    )
    .unwrap();
    assert_eq!(
        Workspace
            .PrepareFile(&Write(&Version(&Workspace), "lost metadata"))
            .unwrap_err()
            .Code,
        "File.MetadataUnsupported"
    );
    assert_eq!(
        std::fs::read_to_string(Dir.path().join("file.txt")).unwrap(),
        "original"
    );
    assert_eq!(
        std::fs::read_to_string(Outside.path().join("secret")).unwrap(),
        "untouched"
    );
}

#[test]
fn BoundedExactReplacementDoesNotAllocateUnboundedExpansion() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    std::fs::write(Dir.path().join("file.txt"), "aa").unwrap();
    let SecondVersion = Version(&Workspace);
    assert_eq!(
        Workspace
            .PrepareFile(&Edit(&SecondVersion, "a", "b", false))
            .unwrap_err()
            .Code,
        "File.Match"
    );
    assert_eq!(
        Workspace
            .PrepareFile(&Edit(&SecondVersion, "missing", "b", false))
            .unwrap_err()
            .Code,
        "File.Match"
    );
    assert_eq!(
        Workspace
            .PrepareFile(&Edit(&SecondVersion, "a", &"b".repeat(MaxFileBytes), true))
            .unwrap_err()
            .Code,
        "File.Limit"
    );
    assert_eq!(
        Apply(&Workspace, &Edit(&SecondVersion, "a", "b", true)).Outcome,
        "Applied"
    );
    assert_eq!(Workspace.InspectFile("file.txt").unwrap()["Text"], "bb");
    assert_eq!(
        Workspace
            .PrepareFile(&Write(&Version(&Workspace), "binary\0"))
            .unwrap_err()
            .Code,
        "File.NotText"
    );
    std::fs::write(Dir.path().join("file.txt"), vec![b'a'; MaxFileBytes + 1]).unwrap();
    assert_eq!(
        Workspace.InspectFile("file.txt").unwrap_err().Code,
        "File.Limit"
    );
    std::fs::write(Dir.path().join("file.txt"), [0xff]).unwrap();
    assert_eq!(
        Workspace.InspectFile("file.txt").unwrap_err().Code,
        "File.NotText"
    );
}

#[test]
fn IndependentWorkspacesCoordinateByDirectoryInode() {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(Dir.path().join("file.txt"), "before").unwrap();
    let Gate = Arc::new(Barrier::new(2));
    let Handles: Vec<_> = ["one", "two"]
        .into_iter()
        .map(|Text| {
            let Workspace = Workspace::Open(Dir.path()).unwrap();
            let Call = Write(&Version(&Workspace), Text);
            let Preview = Workspace.PrepareFile(&Call).unwrap();
            let Gate = Gate.clone();
            std::thread::spawn(move || {
                Gate.wait();
                Workspace.ApplyFile(&Call, &Preview, &Control::default())
            })
        })
        .collect();
    let Outcomes: Vec<_> = Handles
        .into_iter()
        .map(|Handle| Handle.join().unwrap())
        .collect();
    assert_eq!(Outcomes.iter().filter(|Outcome| Outcome.is_ok()).count(), 1);
    assert!(Outcomes.iter().any(|Outcome|matches!(Outcome,Err(MutationError::Known(Error)) if ["File.Busy","File.Conflict"].contains(&Error.Code.as_str()))));
    assert!(
        ["one", "two"].contains(
            &std::fs::read_to_string(Dir.path().join("file.txt"))
                .unwrap()
                .as_str()
        )
    );
}

#[test]
fn MissingIsNotOverwriteAndCancelOrTamperLeavesNoStaging() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Call = Write("Missing", "new");
    let Preview = Workspace.PrepareFile(&Call).unwrap();
    let Control = Control::default();
    Control.Cancel.cancel();
    assert!(
        matches!(Workspace.ApplyFile(&Call,&Preview,&Control),Err(MutationError::Known(Error)) if Error.Code=="Run.Cancelled")
    );
    let mut Bad = Preview.clone();
    Bad.FileChangeDetailsMut().unwrap().Diff.push_str("tamper");
    assert!(
        matches!(Workspace.ApplyFile(&Call,&Bad,&Control::default()),Err(MutationError::Known(Error)) if Error.Code=="Tool.InvalidPreview")
    );
    std::fs::write(Dir.path().join("file.txt"), "External").unwrap();
    assert!(
        matches!(Workspace.ApplyFile(&Call,&Preview,&Control::default()),Err(MutationError::Known(Error)) if Error.Code=="File.Conflict")
    );
    assert_eq!(std::fs::read_dir(Dir.path()).unwrap().count(), 1);
}

#[test]
fn FailureAfterRenameIsUnknownEvenThoughContentChanged() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let Call = Write("Missing", "Committed");
    let Preview = Workspace.PrepareFile(&Call).unwrap();
    let Error = Workspace
        .ApplyFileInner(&Call, &Preview, &Control::default(), || {
            Err(Fault::New("Fixture.AfterRename", "Lost acknowledgement"))
        })
        .unwrap_err();
    assert!(matches!(Error, MutationError::Unknown(_)));
    assert_eq!(
        std::fs::read_to_string(Dir.path().join("file.txt")).unwrap(),
        "Committed"
    );
    assert_eq!(std::fs::read_dir(Dir.path()).unwrap().count(), 1);
}

#[test]
fn UnifiedDiffKeepsUnicodeContextAndFinalNewlineInformation() {
    assert_eq!(
        UnifiedDiff("x", "a\nold\nz\n", "a\n新\nz\n", true),
        "--- a/x\n+++ b/x\n@@ -1,3 +1,3 @@\n a\n-old\n+新\n z\n"
    );
    assert_eq!(
        UnifiedDiff("x", "x", "x\n", true),
        "--- a/x\n+++ b/x\n@@ -1,1 +1,1 @@\n-x\n\\ No newline at end of file\n+x\n"
    );
    assert_eq!(
        UnifiedDiff("x", "", "hi\n", false),
        "--- /dev/null\n+++ b/x\n@@ -0,0 +1,1 @@\n+hi\n"
    );
}

#[test]
fn PreserveAccessAclAndDoNotInheritExtraGrantsOnReplacement() {
    let Dir = tempfile::tempdir().unwrap();
    let Directory = File::open(Dir.path()).unwrap();
    let mut Acl = 2u32.to_le_bytes().to_vec();
    for (Tag, Permissions, Id) in [
        (1u16, 7u16, u32::MAX),
        (2, 4, rustix::process::geteuid().as_raw() + 1),
        (4, 5, u32::MAX),
        (16, 5, u32::MAX),
        (32, 0, u32::MAX),
    ] {
        Acl.extend(Tag.to_le_bytes());
        Acl.extend(Permissions.to_le_bytes());
        Acl.extend(Id.to_le_bytes());
    }
    rustix::fs::fsetxattr(
        &Directory,
        "system.posix_acl_default",
        &Acl,
        rustix::fs::XattrFlags::empty(),
    )
    .unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    Apply(&Workspace, &Write("Missing", "before"));
    let File = File::open(Dir.path().join("file.txt")).unwrap();
    let Before = AccessAcl(&File).unwrap().unwrap();
    let OldMode = File.metadata().unwrap().mode();
    Apply(
        &Workspace,
        &Edit(&Version(&Workspace), "before", "after", false),
    );
    let File = File::open(Dir.path().join("file.txt")).unwrap();
    assert_eq!(AccessAcl(&File).unwrap(), Some(Before));
    assert_eq!(File.metadata().unwrap().mode(), OldMode);
    rustix::fs::fremovexattr(&File, "system.posix_acl_access").unwrap();
    std::fs::set_permissions(
        Dir.path().join("file.txt"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    Apply(
        &Workspace,
        &Edit(&Version(&Workspace), "after", "final", false),
    );
    let File = File::open(Dir.path().join("file.txt")).unwrap();
    assert!(AccessAcl(&File).unwrap().is_none());
    assert_eq!(File.metadata().unwrap().mode() & 0o777, 0o640);
}

#[test]
fn MutationsWithoutTheirTextAreRejectedInsteadOfWritingEmptyContent() {
    let Dir = tempfile::tempdir().unwrap();
    let Workspace = Workspace::Open(Dir.path()).unwrap();
    let mut Incomplete = Write("Missing", "unused");
    Incomplete
        .Arguments
        .as_object_mut()
        .unwrap()
        .remove("Content");
    assert_eq!(
        Workspace.PrepareFile(&Incomplete).unwrap_err().Code,
        "Tool.InvalidArguments"
    );
    let mut Pathless = Write("Missing", "Text");
    Pathless.Arguments.as_object_mut().unwrap().remove("Path");
    assert_eq!(
        Workspace.PrepareFile(&Pathless).unwrap_err().Code,
        "Tool.InvalidArguments"
    );
    Apply(&Workspace, &Write("Missing", "old\n"));
    let mut Edit = Edit(&Version(&Workspace), "old", "new", false);
    Edit.Arguments.as_object_mut().unwrap().remove("NewText");
    assert_eq!(
        Workspace.PrepareFile(&Edit).unwrap_err().Code,
        "Tool.InvalidArguments"
    );
    assert_eq!(
        std::fs::read_to_string(Dir.path().join("file.txt")).unwrap(),
        "old\n"
    );
}
