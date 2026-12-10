//! Runs the programs of hooks: one JSON document in, at most one out.
use super::{
    Running, SANDBOX_WORKSPACE, WorkerIsolation, WorkerSandbox, WorkspaceAccess, isolation,
    verifyFiles,
};
use crate::execution::{Digests, Executable, verify};
use armillaryCore::{Fault, Result, stableJson};
use armillaryProtocol::HookInput;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

/// A hook's program. Its sandbox has no network and cannot write.
pub struct HookProgram {
    pub id: String,
    pub program: PathBuf,
    pub arguments: Vec<String>,
    pub directory: PathBuf,
    /// Paths relative to the directory and their SHA-256 digests.
    pub files: BTreeMap<String, String>,
    pub timeoutSeconds: u64,
    pub readsWorkspace: bool,
}
struct Entry {
    program: HookProgram,
    isolation: WorkerIsolation,
    plan: isolation::Plan,
}
impl HookProgram {
    fn sandboxed<'a>(&'a self, isolation: &'a WorkerIsolation) -> isolation::Program<'a> {
        isolation::Program {
            id: &self.id,
            program: &self.program,
            arguments: &self.arguments,
            directory: &self.directory,
            isolation,
            hasSideEffect: false,
        }
    }
}

#[derive(Default)]
pub struct HookPrograms {
    entries: BTreeMap<String, Entry>,
    launcher: Option<Executable>,
    digests: Digests,
}
impl HookPrograms {
    /// Checks every program; `sandbox` is what the Host offers sandboxes.
    pub fn new(programs: Vec<HookProgram>, sandbox: Option<WorkerSandbox>) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for program in programs {
            verifyFiles(&program.directory, &program.files)?;
            let isolation = WorkerIsolation::Sandbox {
                network: false,
                workspace: if program.readsWorkspace {
                    WorkspaceAccess::Read
                } else {
                    WorkspaceAccess::None
                },
                readOnly: vec![],
                devices: vec![],
            };
            let plan = isolation::plan(&program.sandboxed(&isolation), sandbox.as_ref())?
                .ok_or_else(|| Fault::new("plugin.config", "A hook requires a sandbox"))?;
            let id = program.id.clone();
            let entry = Entry {
                program,
                isolation,
                plan,
            };
            if entries.insert(id, entry).is_some() {
                return Err(Fault::new("plugin.config", "Duplicate hook"));
            }
        }
        Ok(Self {
            entries,
            launcher: sandbox.map(|sandbox| sandbox.launcher),
            digests: Digests::default(),
        })
    }
    /// Runs the program of `input.hook` and returns what it printed, if
    /// anything. `workspace` is the Session's directory, bound read-only when
    /// the program reads it.
    pub async fn run(
        &self,
        mut input: HookInput,
        workspace: &crate::Workspace,
        cancel: &CancellationToken,
    ) -> Result<Option<Value>> {
        let failed = |message: &str| Fault::new("hook.failed", message);
        let entry = self
            .entries
            .get(&input.hook)
            .ok_or_else(|| failed("Hook has no program"))?;
        let launcher = self
            .launcher
            .as_ref()
            .ok_or_else(|| failed("Hook has no sandbox"))?;
        if entry.plan.bindsWorkspace() {
            input.workspace = Some(SANDBOX_WORKSPACE.into());
        }
        let document = stableJson::toVec(&json!(input))
            .map_err(|error| Fault::new("hook.failed", error.to_string()))?;
        verify(launcher, &self.digests)?;
        verifyFiles(&entry.program.directory, &entry.program.files)?;
        let program = entry.program.sandboxed(&entry.isolation);
        let mut launch =
            isolation::command(&program, &entry.plan, launcher, &self.digests, workspace)?;
        let mut running = Running::start(&mut launch)?;
        let result = tokio::select! {
            result = tokio::time::timeout(
                Duration::from_secs(entry.program.timeoutSeconds),
                exchange(&mut running, &document),
            ) => match result {
                Ok(printed) => printed,
                Err(_) => Err(Fault::new("hook.timeout", "Hook exceeded its time limit")),
            },
            _ = cancel.cancelled() => Err(Fault::cancelled()),
        };
        running.end().await;
        let printed = result?;
        if printed.trim_ascii().is_empty() {
            return Ok(None);
        }
        serde_json::from_slice(&printed)
            .map(Some)
            .map_err(|_| Fault::new("hook.invalidOutput", "Hook printed malformed JSON"))
    }
}

async fn exchange(running: &mut Running, document: &[u8]) -> Result<Vec<u8>> {
    let pipe = || Fault::new("hook.failed", "Hook pipe is unavailable");
    let mut input = running.child.stdin.take().ok_or_else(pipe)?;
    let output = running.child.stdout.take().ok_or_else(pipe)?;
    let write = async move {
        // A program may decide without reading its input; its exit status tells
        // whether it succeeded.
        input.write_all(document).await.ok();
    };
    let read = async move {
        let mut printed = Vec::new();
        output
            .take(crate::limits::HOOK_OUTPUT_BYTES + 1)
            .read_to_end(&mut printed)
            .await
            .map(|_| printed)
    };
    let ((), printed) = tokio::join!(write, read);
    let printed = printed.map_err(|_| pipe())?;
    if printed.len() as u64 > crate::limits::HOOK_OUTPUT_BYTES {
        return Err(Fault::new(
            "hook.invalidOutput",
            "Hook printed more than its output limit",
        ));
    }
    let status = running
        .child
        .wait()
        .await
        .map_err(|_| Fault::new("hook.failed", "Hook could not be awaited"))?;
    if !status.success() {
        return Err(Fault::new("hook.failed", "Hook exited with an error"));
    }
    Ok(printed)
}
