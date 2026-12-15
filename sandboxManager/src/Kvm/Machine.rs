use super::*;
use ArmillaryServerPorts::Sandboxes::DevicePorts;
use std::os::unix::fs::FileTypeExt;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, ChildStdin, ChildStdout},
};

/// Why a launch did not produce a running guest.
pub(super) enum LaunchFault {
    /// No emulator process is left: the start failed.
    Gone,
    /// The emulator may still run.
    Uncertain,
}

pub(super) struct Machine {
    Process: Child,
    Control: ChildStdin,
    Replies: BufReader<ChildStdout>,
}

impl Machine {
    pub(super) fn Exited(&mut self) -> Result<bool> {
        self.Process
            .try_wait()
            .map(|Exit| Exit.is_some())
            .map_err(|_| Unavailable())
    }
    pub(super) fn Command(Config: &Config, Slot: &Slot, Intent: &SandboxIntent) -> Result<Command> {
        let mut Command = Command::new(&Config.Launcher);
        Command
            .env_clear()
            .kill_on_drop(true)
            .args([
                "--unshare-all",
                "--die-with-parent",
                "--new-session",
                "--clearenv",
                "--ro-bind",
                "/usr/lib",
                "/usr/lib",
                "--ro-bind",
                "/usr/lib64",
                "/usr/lib64",
                "--symlink",
                "usr/lib",
                "/lib",
                "--symlink",
                "usr/lib64",
                "/lib64",
                "--ro-bind",
                "/usr/share/qemu",
                "/usr/share/qemu",
                "--ro-bind",
                "/usr/share/seabios",
                "/usr/share/seabios",
                "--dev",
                "/dev",
                "--proc",
                "/proc",
                "--tmpfs",
                "/tmp",
                "--dev-bind",
                "/dev/kvm",
                "/dev/kvm",
                "--ro-bind",
            ])
            .arg(&Config.Emulator)
            .args(["/qemu", "--ro-bind"])
            .arg(&Slot.Base)
            .args(["/base.raw", "--bind"])
            .arg(&Slot.Layer)
            .arg("/layer.qcow2");
        if let Some(Root) = &Config.DeviceSockets {
            let Dir = DevicePorts::Directory(Root, &Slot.Assignment, Intent)?;
            DevicePorts::Private(&Dir)?;
            let Owner = Dir.metadata().map_err(|_| Invalid())?.uid();
            for Name in DevicePorts::Names {
                let Path = Dir.join(Name);
                let Meta = Path.symlink_metadata().map_err(|_| Invalid())?;
                if !Meta.file_type().is_socket() || Meta.uid() != Owner || Meta.nlink() != 1 {
                    return Err(Invalid());
                }
                Command.arg("--ro-bind").arg(Path).arg(format!("/{Name}"));
            }
        }
        Command.args(["--", "/qemu"]);
        if Config.DeviceSockets.is_some() {
            Command.args(["-device", "virtio-serial-pci"]);
            for Name in DevicePorts::Names {
                Command
                    .arg("-chardev")
                    .arg(format!(
                        "socket,id={Name},path=/{Name},server=off{}",
                        if Config.Relay { ",reconnect=1" } else { "" }
                    ))
                    .arg("-device")
                    .arg(format!(
                        "virtserialport,chardev={Name},name=armillary.{Name}"
                    ));
            }
        }
        Ok(Command)
    }
    /// Starts the guest. A failure after the process exists ends it and waits
    /// for its exit, so only an emulator that cannot be reaped stays uncertain.
    pub(super) async fn Launch(
        Command: Command,
        Template: &SandboxTemplate,
    ) -> std::result::Result<Self, LaunchFault> {
        let Some(mut Vm) = Self::Spawn(Command, Template) else {
            return Err(LaunchFault::Gone);
        };
        if Vm.Begin().await.is_ok() {
            return Ok(Vm);
        }
        let _ = Vm.Process.start_kill();
        match tokio::time::timeout(Duration::from_secs(10), Vm.Process.wait()).await {
            Ok(Ok(_)) => Err(LaunchFault::Gone),
            _ => Err(LaunchFault::Uncertain),
        }
    }
    fn Spawn(mut Command: Command, Template: &SandboxTemplate) -> Option<Self> {
        let mut Process = Command
            .args([
                "-accel",
                "kvm",
                "-cpu",
                "host",
                "-bios",
                "/usr/share/seabios/bios-256k.bin",
                "-no-user-config",
                "-nodefaults",
                "-display",
                "none",
                "-monitor",
                "none",
                "-serial",
                "none",
                "-nic",
                "none",
                "-sandbox",
                "on,obsolete=deny,elevateprivileges=deny,spawn=deny,resourcecontrol=deny",
                "-blockdev",
                "driver=file,node-name=basefile,filename=/base.raw,read-only=on",
                "-blockdev",
                "driver=raw,node-name=base,file=basefile,read-only=on",
                "-blockdev",
                "driver=file,node-name=layer,filename=/layer.qcow2",
                "-blockdev",
                "driver=qcow2,node-name=disk,file=layer,backing=base",
                "-device",
                "virtio-blk-pci,drive=disk",
                "-S",
                "-qmp",
                "stdio",
                "-smp",
            ])
            .arg(Template.Cpus.to_string())
            .arg("-m")
            .arg(Template.MemoryMiB.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        // Taking the pipes cannot fail after a spawn with both piped; a
        // dropped child is killed on drop.
        Some(Self {
            Control: Process.stdin.take()?,
            Replies: BufReader::new(Process.stdout.take()?),
            Process,
        })
    }
    async fn Begin(&mut self) -> Result<()> {
        if self.Read().await?.get("QMP").is_none() {
            return Err(Invalid());
        }
        self.Execute("qmp_capabilities").await?;
        self.Execute("cont").await?;
        if self.Execute("query-status").await?["running"] != true {
            return Err(Unavailable());
        }
        Ok(())
    }
    async fn Read(&mut self) -> Result<serde_json::Value> {
        let mut Bytes = Vec::new();
        let Size = (&mut self.Replies)
            .take(LimitSandboxManagerFrameBytes)
            .read_until(b'\n', &mut Bytes)
            .await
            .map_err(|_| Unavailable())?;
        if Size == 0 || Bytes.last() != Some(&b'\n') {
            return Err(Invalid());
        }
        serde_json::from_slice(&Bytes).map_err(|_| Invalid())
    }
    async fn Execute(&mut self, Name: &str) -> Result<serde_json::Value> {
        self.Control
            .write_all(format!("{{\"execute\":\"{Name}\"}}\r\n").as_bytes())
            .await
            .map_err(|_| Unavailable())?;
        loop {
            let Reply = self.Read().await?;
            if Reply.get("event").is_some() {
                continue;
            }
            return Reply.get("return").cloned().ok_or_else(Unavailable);
        }
    }
    pub(super) async fn Stop(&mut self) -> Result<()> {
        self.Execute("system_powerdown").await?;
        let Exit = self.Process.wait().await.map_err(|_| Unavailable())?;
        if !Exit.success() {
            return Err(Unavailable());
        }
        Ok(())
    }
}
