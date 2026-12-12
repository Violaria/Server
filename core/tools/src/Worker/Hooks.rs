//! Runs the programs of hooks: one JSON document in, at most one out.
use super::{
    Isolation, Running, SandboxWorkspace, VerifyFiles, WorkerIsolation, WorkerSandbox,
    WorkspaceAccess,
};
use crate::Execution::{Digests, Executable, Verify};
use ArmillaryProtocol::HookInput;
use ArmillaryServerPorts::{Fault, Result, StableJson};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

/// A hook's program. Its sandbox has no network and cannot write.
pub struct HookProgram {
    pub Id: String,
    pub Program: PathBuf,
    pub Arguments: Vec<String>,
    pub Directory: PathBuf,
    /// Paths relative to the directory and their SHA-256 digests. Absent when
    /// the arguments hold the whole program.
    pub Files: Option<BTreeMap<String, String>>,
    pub TimeoutSeconds: u64,
    pub ReadsWorkspace: bool,
}
struct Entry {
    Program: HookProgram,
    Isolation: WorkerIsolation,
    Plan: Isolation::Plan,
}
impl HookProgram {
    fn VerifyFiles(&self) -> Result<()> {
        self.Files
            .as_ref()
            .map_or(Ok(()), |Files| VerifyFiles(&self.Directory, Files))
    }
    fn Sandboxed<'a>(&'a self, Isolation: &'a WorkerIsolation) -> Isolation::Program<'a> {
        Isolation::Program {
            Id: &self.Id,
            Program: &self.Program,
            Arguments: &self.Arguments,
            Directory: &self.Directory,
            Isolation,
            HasSideEffect: false,
        }
    }
}

#[derive(Default)]
pub struct HookPrograms {
    Entries: BTreeMap<String, Entry>,
    Launcher: Option<Executable>,
    Digests: Digests,
}
impl HookPrograms {
    /// Checks every program; `sandbox` is what the Host offers sandboxes.
    pub fn New(Programs: Vec<HookProgram>, Sandbox: Option<WorkerSandbox>) -> Result<Self> {
        let mut Checked = Self {
            Entries: BTreeMap::new(),
            Launcher: Sandbox.as_ref().map(|Sandbox| Sandbox.Launcher.clone()),
            Digests: Digests::default(),
        };
        for Program in Programs {
            Checked.Add(Program, Sandbox.as_ref())?;
        }
        Ok(Checked)
    }
    /// Checks one more program.
    pub fn Add(&mut self, Program: HookProgram, Sandbox: Option<&WorkerSandbox>) -> Result<()> {
        Program.VerifyFiles()?;
        let Isolation = WorkerIsolation::Sandbox {
            Network: false,
            Workspace: if Program.ReadsWorkspace {
                WorkspaceAccess::Read
            } else {
                WorkspaceAccess::None
            },
            ReadOnly: vec![],
            Devices: vec![],
        };
        let Plan = Isolation::Plan(&Program.Sandboxed(&Isolation), Sandbox)?
            .ok_or_else(|| Fault::New("Plugin.Config", "A hook requires a sandbox"))?;
        if self.Entries.contains_key(&Program.Id) {
            return Err(Fault::New("Plugin.Config", "Duplicate hook"));
        }
        self.Entries.insert(
            Program.Id.clone(),
            Entry {
                Program,
                Isolation,
                Plan,
            },
        );
        Ok(())
    }
    /// Runs the program of `input.hook` and returns what it printed, if
    /// anything. `workspace` is the Session's directory, bound read-only when
    /// the program reads it; absent where the Host does not have it.
    pub async fn Run(
        &self,
        mut Input: HookInput,
        Workspace: Option<&crate::Workspace>,
        Cancel: &CancellationToken,
    ) -> Result<Option<Value>> {
        let Failed = |Message: &str| Fault::New("Hook.Failed", Message);
        let Entry = self
            .Entries
            .get(&Input.Hook)
            .ok_or_else(|| Failed("Hook has no program"))?;
        let Launcher = self
            .Launcher
            .as_ref()
            .ok_or_else(|| Failed("Hook has no sandbox"))?;
        if Workspace.is_some() && Entry.Plan.BindsWorkspace() {
            Input.Workspace = Some(SandboxWorkspace.into());
        }
        let Document = StableJson::ToVec(&json!(Input))
            .map_err(|Error| Fault::New("Hook.Failed", Error.to_string()))?;
        Verify(Launcher, &self.Digests)?;
        Entry.Program.VerifyFiles()?;
        let Program = Entry.Program.Sandboxed(&Entry.Isolation);
        let mut Launch =
            Isolation::Command(&Program, &Entry.Plan, Launcher, &self.Digests, Workspace)?;
        let mut Running = Running::Start(&mut Launch)?;
        let Result = tokio::select! {
            Result = tokio::time::timeout(
                Duration::from_secs(Entry.Program.TimeoutSeconds),
                Exchange(&mut Running, &Document),
            ) => match Result {
                Ok(Printed) => Printed,
                Err(_) => Err(Fault::New("Hook.Timeout", "Hook exceeded its time limit")),
            },
            _ = Cancel.cancelled() => Err(Fault::Cancelled()),
        };
        Running.End().await;
        let Printed = Result?;
        if Printed.trim_ascii().is_empty() {
            return Ok(None);
        }
        serde_json::from_slice(&Printed)
            .map(Some)
            .map_err(|_| Fault::New("Hook.InvalidOutput", "Hook printed malformed JSON"))
    }
}

async fn Exchange(Running: &mut Running, Document: &[u8]) -> Result<Vec<u8>> {
    let Pipe = || Fault::New("Hook.Failed", "Hook pipe is unavailable");
    let mut Input = Running.Child.stdin.take().ok_or_else(Pipe)?;
    let Output = Running.Child.stdout.take().ok_or_else(Pipe)?;
    let Write = async move {
        // A program may decide without reading its input; its exit status tells
        // whether it succeeded.
        Input.write_all(Document).await.ok();
    };
    let Read = async move {
        let mut Printed = Vec::new();
        Output
            .take(crate::Limits::HookOutputBytes + 1)
            .read_to_end(&mut Printed)
            .await
            .map(|_| Printed)
    };
    let ((), Printed) = tokio::join!(Write, Read);
    let Printed = Printed.map_err(|_| Pipe())?;
    if Printed.len() as u64 > crate::Limits::HookOutputBytes {
        return Err(Fault::New(
            "Hook.InvalidOutput",
            "Hook printed more than its output limit",
        ));
    }
    let Status = Running
        .Child
        .wait()
        .await
        .map_err(|_| Fault::New("Hook.Failed", "Hook could not be awaited"))?;
    if !Status.success() {
        return Err(Fault::New("Hook.Failed", "Hook exited with an error"));
    }
    Ok(Printed)
}
