//! The command sandbox is shared by pipe execution and the independent PTY holder.
use super::*;
use std::os::fd::AsRawFd;

impl Execution {
    pub(crate) fn SandboxCommand(
        &self,
        Workspace: &Workspace,
        Spec: &CommandPreview,
        Terminal: Option<(File, &Executable)>,
    ) -> Result<crate::Worktree::Sandboxed> {
        let mut Command = Command::new(&self.Config.Launcher.Path);
        Command.args([
            "--unshare-all",
            "--die-with-parent",
            "--new-session",
            "--cap-drop",
            "ALL",
            "--clearenv",
        ]);
        for Directory in crate::SandboxSystem {
            if Path::new(Directory).exists() {
                Command.args(["--ro-bind", Directory, Directory]);
            }
        }
        Command.args(["--bind-fd", "0", "/workspace"]);
        Command.args([
            "--proc",
            "/proc",
            "--dev",
            "/dev",
            "--size",
            &SandboxTemporaryBytes.to_string(),
            "--tmpfs",
            "/tmp",
        ]);
        let mut Sandboxed = crate::Worktree::Sandboxed {
            Command,
            Passed: vec![],
        };
        if let Some(Git) = &Workspace.Git {
            crate::Worktree::BindGitDirectory(&mut Sandboxed, Git)?;
        }
        let Executable = &self.Config.Programs[&Spec.ProgramId];
        let (Canonical, Descriptor) = VerifiedExecutable(Executable, &self.Digests, false)?;
        let Program = if InSystemMount(&Executable.Path) && InSystemMount(&Canonical) {
            Spec.Program.clone()
        } else {
            if Canonical.starts_with(&Workspace.Path) {
                return Err(Fault::New(
                    "Exec.Config",
                    "Standalone executable must be outside the writable workspace",
                ));
            }
            let Mounted = format!("/run/armillary/{}", Spec.ProgramId);
            Sandboxed
                .Command
                .arg("--ro-bind-fd")
                .arg(Descriptor.as_raw_fd().to_string())
                .arg(&Mounted);
            Sandboxed.Passed.push(Descriptor.into());
            Mounted
        };
        let mut Command = Sandboxed.Command;
        Command.args(["--chdir", &format!("/workspace/{}", Spec.Cwd)]);
        for (Key, Value) in &Spec.Environment {
            Command.args(["--setenv", Key, Value]);
        }
        Command.arg("--");
        Command.stdin(Stdio::from(
            Workspace.Directory.try_clone().map_err(TerminalIo)?,
        ));
        if let Some((Slave, Helper)) = Terminal {
            Verify(Helper, &self.Digests)?;
            // Bubblewrap consumes FD 0 for the pinned workspace. The shell
            // duplicates the read/write terminal on FD 1 back to stdin before
            // setsid acquires it as the sandbox command's controlling terminal.
            Command.args([Shell, "-c", r#"exec "$@" <&1"#, Shell]);
            Command.arg(&Helper.Path).args(["--wait", "--ctty"]);
            Command.stdout(Stdio::from(Slave.try_clone().map_err(TerminalIo)?));
            Command.stderr(Stdio::from(Slave));
        } else {
            Command.args([Shell, "-c", r#"exec "$@" </dev/null"#, Shell]);
            Command.stdout(Stdio::piped()).stderr(Stdio::piped());
        }
        Command
            .arg(Limiter)
            .arg(format!("--nproc={SandboxProcesses}"))
            .arg(format!("--as={SandboxAddressSpaceBytes}"))
            .arg("--")
            .arg(Program)
            .args(&Spec.Arguments)
            .env_clear()
            .process_group(0)
            .kill_on_drop(true);
        Ok(crate::Worktree::Sandboxed {
            Command,
            Passed: Sandboxed.Passed,
        })
    }
}

fn TerminalIo(_: std::io::Error) -> Fault {
    Fault::New(
        "Exec.Workspace",
        "Workspace or terminal descriptor is unavailable",
    )
}
