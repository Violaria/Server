//! The command sandbox is shared by pipe execution and the independent PTY holder.
use super::*;
use std::os::fd::AsRawFd;

impl Execution {
    pub(crate) fn sandboxCommand(
        &self,
        workspace: &Workspace,
        spec: &CommandPreview,
        terminal: Option<(File, &Executable)>,
    ) -> Result<crate::worktree::Sandboxed> {
        let mut command = Command::new(&self.config.launcher.path);
        command.args([
            "--unshare-all",
            "--die-with-parent",
            "--new-session",
            "--cap-drop",
            "ALL",
            "--clearenv",
        ]);
        for directory in crate::SANDBOX_SYSTEM {
            if Path::new(directory).exists() {
                command.args(["--ro-bind", directory, directory]);
            }
        }
        command.args(["--bind-fd", "0", "/workspace"]);
        command.args([
            "--proc",
            "/proc",
            "--dev",
            "/dev",
            "--size",
            &SANDBOX_TEMPORARY_BYTES.to_string(),
            "--tmpfs",
            "/tmp",
        ]);
        let mut sandboxed = crate::worktree::Sandboxed {
            command,
            passed: vec![],
        };
        if let Some(git) = &workspace.git {
            crate::worktree::bindGitDirectory(&mut sandboxed, git)?;
        }
        let executable = &self.config.programs[&spec.programId];
        let (canonical, descriptor) = verifiedExecutable(executable, &self.digests, false)?;
        let program = if inSystemMount(&executable.path) && inSystemMount(&canonical) {
            spec.program.clone()
        } else {
            if canonical.starts_with(&workspace.path) {
                return Err(Fault::new(
                    "exec.config",
                    "Standalone executable must be outside the writable workspace",
                ));
            }
            let mounted = format!("/run/armillary/{}", spec.programId);
            sandboxed
                .command
                .arg("--ro-bind-fd")
                .arg(descriptor.as_raw_fd().to_string())
                .arg(&mounted);
            sandboxed.passed.push(descriptor.into());
            mounted
        };
        let mut command = sandboxed.command;
        command.args(["--chdir", &format!("/workspace/{}", spec.cwd)]);
        for (key, value) in &spec.environment {
            command.args(["--setenv", key, value]);
        }
        command.arg("--");
        command.stdin(Stdio::from(
            workspace.directory.try_clone().map_err(terminalIo)?,
        ));
        if let Some((slave, helper)) = terminal {
            verify(helper, &self.digests)?;
            // Bubblewrap consumes FD 0 for the pinned workspace. The shell
            // duplicates the read/write terminal on FD 1 back to stdin before
            // setsid acquires it as the sandbox command's controlling terminal.
            command.args([SHELL, "-c", r#"exec "$@" <&1"#, SHELL]);
            command.arg(&helper.path).args(["--wait", "--ctty"]);
            command.stdout(Stdio::from(slave.try_clone().map_err(terminalIo)?));
            command.stderr(Stdio::from(slave));
        } else {
            command.args([SHELL, "-c", r#"exec "$@" </dev/null"#, SHELL]);
            command.stdout(Stdio::piped()).stderr(Stdio::piped());
        }
        command
            .arg(LIMITER)
            .arg(format!("--nproc={SANDBOX_PROCESSES}"))
            .arg(format!("--as={SANDBOX_ADDRESS_SPACE_BYTES}"))
            .arg("--")
            .arg(program)
            .args(&spec.arguments)
            .env_clear()
            .process_group(0)
            .kill_on_drop(true);
        Ok(crate::worktree::Sandboxed {
            command,
            passed: sandboxed.passed,
        })
    }
}

fn terminalIo(_: std::io::Error) -> Fault {
    Fault::new(
        "exec.workspace",
        "Workspace or terminal descriptor is unavailable",
    )
}
