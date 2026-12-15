//! Fixed inventory: every entry reserves its full budget before the service
//! listens. Only this process may own the disk root. Unknown layers are kept.
use super::*;
use sha2::{Digest as _, Sha256};
use std::{fs::File, os::unix::fs::MetadataExt, process::Stdio};
use tokio::{process::Command, sync::Mutex};

mod Machine;
use Machine::Machine as GuestProcess;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub Templates: PathBuf,
    pub Disks: PathBuf,
    pub DeviceSockets: Option<PathBuf>,
    /// The manager owns the device sockets and relays them to a Host on
    /// another machine; the hypervisor reconnects after each hang-up.
    #[serde(default)]
    pub Relay: bool,
    pub ImageTool: PathBuf,
    pub Emulator: PathBuf,
    pub Launcher: PathBuf,
    pub MaxInstances: u64,
    pub MaxCpus: u64,
    pub MaxMemoryMiB: u64,
    pub MaxDiskGiB: u64,
}

struct Slot {
    Assignment: SandboxAssignment,
    Base: PathBuf,
    Stamp: (u64, u64, i64, i64, u64),
    Layer: PathBuf,
    Machine: Mutex<Option<GuestProcess>>,
}

pub struct Kvm {
    Config: Config,
    Slots: BTreeMap<String, Slot>,
    _Exclusive: File,
}

fn Canonical(Path: &Path) -> Result<()> {
    if !Path.is_absolute() || Path.canonicalize().map_err(|_| Invalid())? != Path {
        return Err(Invalid());
    }
    Ok(())
}

fn Stamp(Path: &Path) -> Result<(u64, u64, i64, i64, u64)> {
    let Meta = Path.symlink_metadata().map_err(|_| Invalid())?;
    if !Meta.is_file() || !Meta.permissions().readonly() || Meta.len() == 0 {
        return Err(Invalid());
    }
    Ok((
        Meta.dev(),
        Meta.ino(),
        Meta.ctime(),
        Meta.ctime_nsec(),
        Meta.len(),
    ))
}

fn Verify(Path: &Path, Template: &SandboxTemplate) -> Result<(u64, u64, i64, i64, u64)> {
    Canonical(Path)?;
    let Before = Stamp(Path)?;
    if Before.4 > Template.DiskGiB * (1 << 30) {
        return Err(Invalid());
    }
    let mut Source = File::open(Path).map_err(|_| Invalid())?;
    let mut Hash = Sha256::new();
    std::io::copy(&mut Source, &mut Hash).map_err(|_| Invalid())?;
    if format!("{:x}", Hash.finalize()) != Template.Digest || Stamp(Path)? != Before {
        return Err(Invalid());
    }
    Ok(Before)
}

impl Kvm {
    /// Run on a blocking thread. No disk is created until the entire
    /// inventory, its templates and the capacity reservation have passed.
    pub fn Open(Config: Config, Entries: &[SandboxAssignment]) -> Result<Self> {
        for Path in [
            &Config.Templates,
            &Config.Disks,
            &Config.ImageTool,
            &Config.Emulator,
            &Config.Launcher,
        ] {
            Canonical(Path)?;
        }
        if let Some(Root) = &Config.DeviceSockets {
            ArmillaryServerPorts::Sandboxes::DevicePorts::Private(Root).map_err(|_| Invalid())?;
            for Path in [&Config.Disks, &Config.Templates] {
                if Root.starts_with(Path) || Path.starts_with(Root) {
                    return Err(Invalid());
                }
            }
        }
        if Config.Disks.starts_with(&Config.Templates)
            || Config.Templates.starts_with(&Config.Disks)
            || !Config.Disks.is_dir()
            || !Config.Templates.is_dir()
            || Config.Disks.metadata().map_err(|_| Invalid())?.mode() & 0o077 != 0
            || Entries.len() > LimitSandboxInventoryEntries as usize
        {
            return Err(Invalid());
        }
        let Root = File::open(&Config.Disks).map_err(|_| Invalid())?;
        Root.try_lock()
            .map_err(|_| Fault::New("Sandbox.Busy", "Disk root already in use"))?;
        let mut Used = (0, 0, 0);
        let mut Slots = BTreeMap::new();
        let mut Layers = std::collections::BTreeSet::new();
        for Entry in Entries {
            ValidateDocument("SandboxAssignment", &serde_json::json!(Entry))
                .map_err(|_| Invalid())?;
            let Template = &Entry.Template;
            if Template.NetworkProfile != "Isolated"
                || Template.Digest != Entry.Identity.TemplateDigest
            {
                return Err(Invalid());
            }
            Used.0 += Template.Cpus;
            Used.1 += Template.MemoryMiB;
            Used.2 += Template.DiskGiB;
            if Entries.len() as u64 > Config.MaxInstances
                || Used.0 > Config.MaxCpus
                || Used.1 > Config.MaxMemoryMiB
                || Used.2 > Config.MaxDiskGiB
            {
                return Err(Fault::New(
                    "Sandbox.Capacity",
                    "Inventory exceeds the host reservation",
                ));
            }
            let Base = Config.Templates.join(format!("{}.raw", Template.Id));
            let Layer = Config
                .Disks
                .join(format!("{}.qcow2", Digest(&Encode(Entry)?)));
            let Slot = Slot {
                Stamp: Verify(&Base, Template)?,
                Base,
                Layer: Layer.clone(),
                Assignment: Entry.clone(),
                Machine: Mutex::new(None),
            };
            if !Layers.insert(Layer)
                || Slots
                    .insert(Entry.Identity.InstanceId.clone(), Slot)
                    .is_some()
            {
                return Err(Invalid());
            }
        }
        for File in Config.Disks.read_dir().map_err(|_| Invalid())? {
            let Path = File.map_err(|_| Invalid())?.path();
            if !Layers.contains(&Path) || !ValidLayer(&Path) {
                return Err(Invalid());
            }
        }
        Ok(Self {
            Config,
            Slots,
            _Exclusive: Root,
        })
    }

    async fn Create(&self, Slot: &Slot, End: Instant) -> Outcome {
        if !matches!(Slot.Layer.try_exists(), Ok(false)) {
            return Outcome::Failed;
        }
        let Ok(Temp) = tempfile::NamedTempFile::new_in(&self.Config.Disks) else {
            return Outcome::Failed;
        };
        let Created = Command::new(&self.Config.ImageTool)
            .env_clear()
            .kill_on_drop(true)
            .args(["create", "-q", "-f", "qcow2"])
            .arg(Temp.path())
            .arg(format!("{}G", Slot.Assignment.Template.DiskGiB))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        if !Created.is_ok_and(|Status| Status.success()) || Instant::now() >= End {
            return Outcome::Failed;
        }
        let Path = Slot.Layer.clone();
        let Ok(Root) = self._Exclusive.try_clone() else {
            return Outcome::Failed;
        };
        match tokio::task::spawn_blocking(move || {
            if Temp.as_file().sync_all().is_err() || Instant::now() >= End {
                return Outcome::Failed;
            }
            if Temp.persist_noclobber(Path).is_err() || Root.sync_all().is_err() {
                return Outcome::Unknown;
            }
            Outcome::Succeeded
        })
        .await
        {
            Ok(Value) => Value,
            Err(_) => Outcome::Unknown,
        }
    }
}

/// Whether no process names the disk among its arguments. The launcher
/// receives the layer's path as an argument, and its emulator ends with it.
fn Unheld(Layer: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Name = Layer.as_os_str().as_bytes();
    let Ok(Entries) = std::fs::read_dir("/proc") else {
        return false;
    };
    for Entry in Entries.flatten() {
        if !Entry.file_name().as_bytes().iter().all(u8::is_ascii_digit) {
            continue;
        }
        // A process that ends meanwhile has nothing to read.
        if let Ok(Line) = std::fs::read(Entry.path().join("cmdline"))
            && Line
                .split(|Byte| *Byte == 0)
                .any(|Argument| Argument == Name)
        {
            return false;
        }
    }
    true
}

fn ValidLayer(Path: &Path) -> bool {
    Path.symlink_metadata().is_ok_and(|Meta| {
        Meta.is_file() && Meta.nlink() == 1 && Meta.mode() & 0o077 == 0 && Meta.len() > 0
    })
}

#[async_trait]
impl Backend for Kvm {
    fn LayerExists(&self, Target: &SandboxAssignment) -> Result<Option<bool>> {
        let Slot = self
            .Slots
            .get(&Target.Identity.InstanceId)
            .ok_or_else(Invalid)?;
        if &Slot.Assignment != Target {
            return Err(Invalid());
        }
        let Present = Slot.Layer.try_exists().map_err(|_| Invalid())?;
        if Present && !ValidLayer(&Slot.Layer) {
            return Err(Invalid());
        }
        Ok(Some(Present))
    }

    fn Running(&self, Target: &SandboxAssignment) -> bool {
        let Some(Slot) = self.Slots.get(&Target.Identity.InstanceId) else {
            return false;
        };
        let Ok(mut Child) = Slot.Machine.try_lock() else {
            return false;
        };
        Slot.Assignment == *Target
            && Child
                .as_mut()
                .is_some_and(|Machine| matches!(Machine.Exited(), Ok(false)))
    }

    fn Idle(&self, Target: &SandboxAssignment) -> bool {
        let Some(Slot) = self.Slots.get(&Target.Identity.InstanceId) else {
            return false;
        };
        Slot.Assignment == *Target
            && Slot
                .Machine
                .try_lock()
                .is_ok_and(|Machine| Machine.is_none())
            && Unheld(&Slot.Layer)
    }

    fn Supports(&self, Action: &SandboxAction) -> bool {
        matches!(
            Action,
            SandboxAction::Create
                | SandboxAction::Start
                | SandboxAction::Stop
                | SandboxAction::Reset
                | SandboxAction::Destroy
        )
    }
    async fn Apply(
        &self,
        Target: &SandboxAssignment,
        Intent: &SandboxIntent,
        End: Instant,
    ) -> Outcome {
        let Some(Slot) = self.Slots.get(&Intent.InstanceId) else {
            return Outcome::Failed;
        };
        if &Slot.Assignment != Target {
            return Outcome::Failed;
        }
        let mut Running = Slot.Machine.lock().await;
        if Instant::now() >= End {
            return Outcome::Failed;
        }
        if let Some(Child) = Running.as_mut() {
            match Child.Exited() {
                Ok(true) => *Running = None,
                Ok(false) => (),
                Err(_) => return Outcome::Unknown,
            }
        }
        if Intent.Operation.Action == SandboxAction::Stop {
            if let Some(Child) = Running.as_mut() {
                if Child.Stop().await.is_err() {
                    return Outcome::Unknown;
                }
                *Running = None;
            }
            return Outcome::Succeeded;
        }
        if Stamp(&Slot.Base).ok() != Some(Slot.Stamp) {
            return Outcome::Failed;
        }
        match Intent.Operation.Action {
            SandboxAction::Reset | SandboxAction::Destroy
                if Running.is_none() && ValidLayer(&Slot.Layer) =>
            {
                let Ok(Digest) = ArmillaryServerPorts::Sandboxes::ActionDigest(
                    Target,
                    &Intent.Operation.Action,
                    Intent.Retirement.as_ref(),
                ) else {
                    return Outcome::Failed;
                };
                if Digest != Intent.Operation.ParametersDigest {
                    return Outcome::Failed;
                }
                if let Some(Next) = Intent
                    .Retirement
                    .as_ref()
                    .and_then(|Plan| Plan.Replacement.as_ref())
                {
                    let mut Assignment = Target.clone();
                    Assignment.Identity = Next.clone();
                    let Ok(Encoded) = Encode(&Assignment) else {
                        return Outcome::Failed;
                    };
                    let New = SlotReplacement(
                        Slot,
                        Assignment,
                        self.Config
                            .Disks
                            .join(format!("{}.qcow2", crate::Digest(&Encoded))),
                    );
                    match self.Create(&New, End).await {
                        Outcome::Succeeded => (),
                        Other => return Other,
                    }
                }
                // The old generation is never unlinked before a clean replacement
                // is durable. Ambiguity freezes the claim and any remaining files.
                let Path = Slot.Layer.clone();
                let Ok(Root) = self._Exclusive.try_clone() else {
                    return Outcome::Unknown;
                };
                match tokio::task::spawn_blocking(move || {
                    Instant::now() < End
                        && ValidLayer(&Path)
                        && std::fs::remove_file(&Path).is_ok()
                        && Root.sync_all().is_ok()
                        && matches!(Path.try_exists(), Ok(false))
                })
                .await
                {
                    Ok(true) => Outcome::Succeeded,
                    _ => Outcome::Unknown,
                }
            }
            SandboxAction::Create if Running.is_none() => self.Create(Slot, End).await,
            SandboxAction::Start if ValidLayer(&Slot.Layer) => {
                if Running.is_none() {
                    let Ok(Command) = GuestProcess::Command(&self.Config, Slot, Intent) else {
                        return Outcome::Failed;
                    };
                    match GuestProcess::Launch(Command, &Slot.Assignment.Template).await {
                        Ok(Child) => *Running = Some(Child),
                        Err(Machine::LaunchFault::Gone) => return Outcome::Failed,
                        Err(Machine::LaunchFault::Uncertain) => return Outcome::Unknown,
                    }
                }
                Outcome::Succeeded
            }
            _ => Outcome::Failed,
        }
    }
}

fn SlotReplacement(Old: &Slot, Assignment: SandboxAssignment, Layer: PathBuf) -> Slot {
    Slot {
        Assignment,
        Layer,
        Base: Old.Base.clone(),
        Stamp: Old.Stamp,
        Machine: Mutex::new(None),
    }
}
