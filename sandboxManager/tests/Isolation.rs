#![cfg(target_os = "linux")]
use ArmillaryProtocol::{SandboxAction, SandboxAssignment, SandboxIntent};
use ArmillarySandboxManager::{
    Backend,
    Kvm::{Config, Kvm},
    Manager, Outcome,
};
use ArmillaryServerPorts::Digest;
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, path::Path, time::Duration};
use tokio::time::Instant;

fn Entry() -> SandboxAssignment {
    let Hash = Digest(b"template");
    serde_json::from_value(json!({
        "SandboxId":"sandbox",
        "Identity":{"ManagerId":"manager","InstanceId":"vm","Generation":3,"PrincipalId":"guest","DeviceId":"device","KeyId":"guest-key","FolderId":"work","TemplateDigest":Hash},
        "Template":{"Id":"base","Digest":Hash,"Cpus":2,"MemoryMiB":512,"DiskGiB":1,"NetworkProfile":"Isolated"}
    })).unwrap()
}

fn Configured(Root: &Path) -> Config {
    let Templates = Root.join("templates");
    let Disks = Root.join("layers");
    if !Templates.exists() {
        fs::create_dir(&Templates).unwrap();
        fs::create_dir(&Disks).unwrap();
        fs::set_permissions(&Disks, fs::Permissions::from_mode(0o700)).unwrap();
        let Base = Templates.join("base.raw");
        fs::write(&Base, b"template").unwrap();
        fs::set_permissions(Base, fs::Permissions::from_mode(0o400)).unwrap();
    }
    Config {
        Templates,
        Disks,
        DeviceSockets: None,
        Relay: false,
        Launcher: "/usr/bin/true".into(),
        Emulator: "/usr/bin/true".into(),
        ImageTool: "/usr/bin/true".into(),
        MaxInstances: 2,
        MaxCpus: 2,
        MaxMemoryMiB: 1024,
        MaxDiskGiB: 2,
    }
}

fn Intent(Action: SandboxAction) -> SandboxIntent {
    serde_json::from_value(json!({"InstanceId":"vm","ApprovalId":"example","ApprovalExpiresAtUnixMs":1234,"Operation":{
        "Action":Action,"State":"Approved","Id":"op","ParametersDigest":"b".repeat(64),"ExpectedGeneration":3,"PrincipalId":"admin","SandboxId":"sandbox"
    }})).unwrap()
}

#[test]
fn AnUnrecognizedNetworkOrChangedTemplateIsRejectedBeforeAllocation() {
    let Root = tempfile::tempdir().unwrap();
    for Profile in ["Direct", "Proxy"] {
        let mut Other = Entry();
        Other.Template.NetworkProfile = Profile.into();
        assert!(Kvm::Open(Configured(Root.path()), &[Other]).is_err());
    }
    let mut Changed = Entry();
    Changed.Identity.TemplateDigest = "0".repeat(64);
    Changed.Template.Digest = Changed.Identity.TemplateDigest.clone();
    assert!(Kvm::Open(Configured(Root.path()), &[Changed]).is_err());
    assert_eq!(fs::read_dir(Root.path().join("layers")).unwrap().count(), 0);
}

#[test]
fn CompetingOwnersAndOverReservationAreRefused() {
    let Dir = tempfile::tempdir().unwrap();
    let Config = Configured(Dir.path());
    let mut Second = Entry();
    Second.Identity.InstanceId = "second".into();
    Second.SandboxId = "second".into();
    Second.Identity.DeviceId = "second".into();
    assert_eq!(
        Kvm::Open(Config, &[Entry(), Second]).err().unwrap().Code,
        "Sandbox.Capacity"
    );
    let _Holder = Kvm::Open(Configured(Dir.path()), &[Entry()]).unwrap();
    assert_eq!(
        Kvm::Open(Configured(Dir.path()), &[Entry()])
            .err()
            .unwrap()
            .Code,
        "Sandbox.Busy"
    );
}

#[test]
fn OrphansFreezeTheDiskRoot() {
    let Dir = tempfile::tempdir().unwrap();
    let Config = Configured(Dir.path());
    let Orphan = Config.Disks.join("orphan.qcow2");
    fs::write(&Orphan, "retain").unwrap();
    assert!(Kvm::Open(Config, &[Entry()]).is_err());
    assert_eq!(fs::read_to_string(Orphan).unwrap(), "retain");
}

#[tokio::test]
async fn ConcurrentCreatesPublishExactlyOneLayerAndNeverReplaceIt() {
    let Dir = tempfile::tempdir().unwrap();
    let mut Config = Configured(Dir.path());
    let Disk = Config.Disks.clone();
    let Fixture = Dir.path().join("image-tool");
    fs::write(&Fixture, "#!/bin/sh\nprintf 'unique layer' > \"$5\"\n").unwrap();
    fs::set_permissions(&Fixture, fs::Permissions::from_mode(0o700)).unwrap();
    Config.ImageTool = Fixture;
    let Backend = Kvm::Open(Config, &[Entry()]).unwrap();
    let End = Instant::now() + Duration::from_secs(10);
    let Entry = Entry();
    let Create = Intent(SandboxAction::Create);
    let (First, Second) = tokio::join!(
        Backend.Apply(&Entry, &Create, End),
        Backend.Apply(&Entry, &Create, End)
    );
    assert!(matches!(
        (First, Second),
        (Outcome::Succeeded, Outcome::Failed) | (Outcome::Failed, Outcome::Succeeded)
    ));
    let Layers: Vec<_> = fs::read_dir(Disk).unwrap().collect();
    assert_eq!(Layers.len(), 1);
    assert_eq!(
        fs::read_to_string(Layers[0].as_ref().unwrap().path()).unwrap(),
        "unique layer"
    );
    assert_eq!(
        fs::read_to_string(Dir.path().join("templates/base.raw")).unwrap(),
        "template"
    );
    // The layer was made outside the journal. Even the correct filename
    // and assignment cannot make a fresh journal accept this disk.
    drop(Backend);
    let Reopened = Reopen(Dir.path(), &Entry).await;
    assert!(
        Manager::Open(
            "manager".into(),
            vec![Entry],
            &Dir.path().join("empty.sqlite"),
            Some(std::sync::Arc::new(Reopened))
        )
        .await
        .is_err()
    );
    assert_eq!(fs::read_dir(Dir.path().join("layers")).unwrap().count(), 1);
}

/// Opens the backend again once its lock is free. A child that another test
/// forks inherits the descriptor of the disk root until it executes.
async fn Reopen(Root: &Path, Entry: &SandboxAssignment) -> Kvm {
    let End = Instant::now() + Duration::from_secs(5);
    loop {
        match Kvm::Open(Configured(Root), std::slice::from_ref(Entry)) {
            Ok(Backend) => return Backend,
            Err(Error) if Error.Code == "Sandbox.Busy" && Instant::now() < End => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(Error) => panic!("{Error:?}"),
        }
    }
}

fn Tool(Root: &Path, Name: &str, Body: &str) -> std::path::PathBuf {
    let File = Root.join(Name);
    fs::write(&File, format!("#!/bin/sh\nset -eu\n{Body}\n")).unwrap();
    fs::set_permissions(&File, fs::Permissions::from_mode(0o700)).unwrap();
    File
}

#[tokio::test]
async fn PowerRequiresAnIsolatedKvmAndConfirmedQmpReplies() {
    let Dir = tempfile::tempdir().unwrap();
    let Root = Dir.path();
    let mut Config = Configured(Root);
    Config.ImageTool = Tool(Root, "create", r#"printf 'layer' > "$5""#);
    Config.Launcher = Tool(
        Root,
        "launch",
        r#"
case " $* " in
  *" --unshare-all "*" --dev-bind /dev/kvm /dev/kvm "*" -accel kvm "*" -nic none "*" -qmp stdio "*) ;;
  *) exit 1 ;;
esac
printf '%s\n' '{"QMP":{}}'
for command in qmp_capabilities cont query-status system_powerdown
do
    IFS= read -r line
    case "$line" in *\"$command\"*) ;; *) exit 1 ;; esac
    printf '%s\n' '{"event":"RESUME"}' '{"return":{"running":true}}'
done
"#,
    );
    let Target = Entry();
    let Driver = Kvm::Open(Config, std::slice::from_ref(&Target)).unwrap();
    let End = Instant::now() + Duration::from_secs(10);
    for Action in [
        SandboxAction::Create,
        SandboxAction::Start,
        SandboxAction::Stop,
        SandboxAction::Start,
        SandboxAction::Stop,
    ] {
        assert!(matches!(
            tokio::time::timeout_at(End, Driver.Apply(&Target, &Intent(Action), End))
                .await
                .unwrap(),
            Outcome::Succeeded
        ));
    }
    drop(Driver);
    // Missing KVM or a failed launcher must never silently use emulation:
    // a launcher that exits and is reaped is a failed start.
    let Driver = Kvm::Open(Configured(Root), std::slice::from_ref(&Target)).unwrap();
    assert!(matches!(
        Driver
            .Apply(&Target, &Intent(SandboxAction::Start), End)
            .await,
        Outcome::Failed
    ));
    assert_eq!(fs::read_dir(Root.join("layers")).unwrap().count(), 1);
}

#[tokio::test]
async fn DeviceSocketsArePrivateAndBoundToOneApprovedBoot() {
    use ArmillaryServerPorts::Sandboxes::DevicePorts;
    use std::os::unix::{fs::symlink, net::UnixListener};
    let Root = tempfile::tempdir().unwrap();
    let Sockets = Root.path().join("s");
    fs::create_dir(&Sockets).unwrap();
    fs::set_permissions(&Sockets, fs::Permissions::from_mode(0o755)).unwrap();
    let Launched = Root.path().join("launched");
    let Mutate = || {
        let mut Config = Configured(Root.path());
        Config.DeviceSockets = Some(Sockets.clone());
        Config.Launcher = Tool(
            Root.path(),
            "launch",
            &format!("touch '{}'", Launched.display()),
        );
        Config
    };
    assert!(Kvm::Open(Mutate(), &[Entry()]).is_err());
    fs::set_permissions(&Sockets, fs::Permissions::from_mode(0o700)).unwrap();
    let Kvm = Kvm::Open(Mutate(), &[Entry()]).unwrap();
    let Target = Entry();
    let mut Start = Intent(SandboxAction::Start);
    Start.Operation.ParametersDigest =
        ArmillarySandboxManager::ParametersDigest(&Target, &SandboxAction::Start).unwrap();
    let Dir = DevicePorts::Directory(&Sockets, &Target, &Start).unwrap();
    let mut Other = Start.clone();
    Other.Operation.Id = "different".into();
    assert_ne!(
        Dir,
        DevicePorts::Directory(&Sockets, &Target, &Other).unwrap()
    );
    Other.Operation.ExpectedGeneration += 1;
    assert!(DevicePorts::Directory(&Sockets, &Target, &Other).is_err());
    let End = Instant::now() + Duration::from_secs(5);
    let Layer = Root.path().join("layers").join(format!(
        "{}.qcow2",
        Digest(&serde_json::to_vec(&Target).unwrap())
    ));
    fs::write(&Layer, b"layer").unwrap();
    fs::set_permissions(&Layer, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        Kvm.Apply(&Target, &Start, End).await,
        Outcome::Failed
    ));
    fs::create_dir(&Dir).unwrap();
    fs::set_permissions(&Dir, fs::Permissions::from_mode(0o700)).unwrap();
    let _Pair = UnixListener::bind(Dir.join("pair")).unwrap();
    let _Calls = UnixListener::bind(Dir.join("calls")).unwrap();
    symlink(Dir.join("calls"), Dir.join("requests")).unwrap();
    assert!(matches!(
        Kvm.Apply(&Target, &Start, End).await,
        Outcome::Failed
    ));
    assert!(!Launched.exists());
    fs::remove_file(Dir.join("requests")).unwrap();
    let _Requests = UnixListener::bind(Dir.join("requests")).unwrap();
    // The test launcher exits without a QMP greeting, so the start fails.
    // Only a complete socket set progresses as far as spawning it.
    assert!(matches!(
        Kvm.Apply(&Target, &Start, End).await,
        Outcome::Failed
    ));
    assert!(Launched.exists());
}

#[tokio::test]
async fn ReplacementRequiresAnExactPlanAndDestructionRemovesOnlyThatGeneration() {
    use ArmillaryProtocol::SandboxRetirement;
    use ArmillaryServerPorts::Sandboxes::ActionDigest;
    let Dir = tempfile::tempdir().unwrap();
    let mut Config = Configured(Dir.path());
    Config.ImageTool = Tool(Dir.path(), "image", "printf clean > \"$5\"");
    let Disk = Config.Disks.clone();
    let Old = Entry();
    let mut Next = Old.clone();
    Next.Identity.Generation += 1;
    Next.Identity.KeyId = "other-key".into();
    Next.Identity.DeviceId = "other-device".into();
    Next.Identity.FolderId = "other-folder".into();
    let Backend = Kvm::Open(Config, std::slice::from_ref(&Old)).unwrap();
    let End = Instant::now() + Duration::from_secs(10);
    assert!(matches!(
        Backend
            .Apply(&Old, &Intent(SandboxAction::Create), End)
            .await,
        Outcome::Succeeded
    ));
    let Prior = fs::read_dir(&Disk).unwrap().next().unwrap().unwrap().path();
    fs::write(&Prior, "old data").unwrap();
    let mut Reset = Intent(SandboxAction::Reset);
    Reset.Retirement = Some(SandboxRetirement {
        Discard: true,
        Saved: None,
        Replacement: Some(Next.Identity.clone()),
    });
    assert!(matches!(
        Backend.Apply(&Old, &Reset, End).await,
        Outcome::Failed
    ));
    assert_eq!(fs::read_to_string(&Prior).unwrap(), "old data");
    Reset.Operation.ParametersDigest =
        ActionDigest(&Old, &SandboxAction::Reset, Reset.Retirement.as_ref()).unwrap();
    assert!(matches!(
        Backend.Apply(&Old, &Reset, End).await,
        Outcome::Succeeded
    ));
    assert!(!Prior.exists());
    drop(Backend);
    let New = Kvm::Open(Configured(Dir.path()), std::slice::from_ref(&Next)).unwrap();
    assert!(New.LayerExists(&Next).unwrap().unwrap());
    assert_eq!(
        fs::read_to_string(fs::read_dir(&Disk).unwrap().next().unwrap().unwrap().path()).unwrap(),
        "clean"
    );
    let mut Destroy = Intent(SandboxAction::Destroy);
    Destroy.Operation.ExpectedGeneration = Next.Identity.Generation;
    Destroy.Retirement = Some(SandboxRetirement {
        Discard: true,
        Saved: None,
        Replacement: None,
    });
    Destroy.Operation.ParametersDigest =
        ActionDigest(&Next, &SandboxAction::Destroy, Destroy.Retirement.as_ref()).unwrap();
    assert!(matches!(
        New.Apply(&Next, &Destroy, End).await,
        Outcome::Succeeded
    ));
    assert_eq!(fs::read_dir(Disk).unwrap().count(), 0);
    assert_eq!(
        fs::read_to_string(Dir.path().join("templates/base.raw")).unwrap(),
        "template"
    );
}
