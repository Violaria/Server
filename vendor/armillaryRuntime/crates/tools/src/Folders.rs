//! The tools of a Session that works in a folder of a computer. They have the
//! names, arguments and results of the Host's own file, search and command
//! tools; the computer runs them.
use crate::FileFailure;
use ArmillaryCore::{
    CommandPreview, Digest, Fault, Result, Schemas::SchemaCache, SessionContext, ToolSpec,
};
use ArmillaryProtocol::{
    CommandPreview, ComputerPlatform, Folder, SideEffect, ToolCall, ToolPreview, ToolResult,
};
use async_trait::async_trait;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

const TimeoutSeconds: u64 = 120;

/// Reaches the computers.
#[async_trait]
pub trait Computers: Send + Sync {
    /// Refuses a call that its computer cannot take now.
    fn Reach(&self, Folder: &Folder) -> Result<()>;
    /// The preview of a change, as the computer sees its files now.
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Folder: &Folder,
        Call: &ToolCall,
    ) -> Result<ToolPreview>;
    /// Runs a call. An error means that a change may or may not have been made.
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Folder: &Folder,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
    ) -> Result<ToolResult>;
}

/// The refusal of something that only a directory of the Host has.
pub fn Unsupported() -> Fault {
    Fault::New(
        "Workspace.Folder",
        "This is not available to a Session that works in a folder of a computer",
    )
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    Command: String,
    Cwd: Option<String>,
    TimeoutSeconds: Option<u64>,
}

/// The shell that runs the commands of a computer, and what precedes the command.
fn Shell(Platform: &ComputerPlatform) -> (&'static str, &'static [&'static str]) {
    match Platform {
        ComputerPlatform::Windows => ("powershell", &["-NoProfile", "-Command"]),
        ComputerPlatform::Macos | ComputerPlatform::Linux => ("bash", &["-c"]),
    }
}

/// `Exec` in a folder: a command line for the shell of the computer, run as its
/// operator.
pub(crate) struct Exec {
    Validator: Arc<jsonschema::Validator>,
    Schema: serde_json::Value,
}
impl Exec {
    pub(crate) fn New(Schemas: &SchemaCache) -> Result<Self> {
        let Schema = json!({"type":"object","additionalProperties":false,"required":["Command"],"properties":{
            "Command":{"type":"string","minLength":1,"maxLength":16384},
            "Cwd":{"type":"string","minLength":1,"maxLength":4096},
            "TimeoutSeconds":{"type":"integer","minimum":1,"maximum":crate::Limits::ExecTimeoutSeconds}}});
        Ok(Self {
            Validator: Schemas
                .Compiled(&Schema)
                .map_err(|Error| Fault::New("Tool.Schema", Error))?,
            Schema,
        })
    }
    pub(crate) fn Describe(&self, Platform: &ComputerPlatform) -> ToolSpec {
        let (System, Reader) = match Platform {
            ComputerPlatform::Windows => (
                "Windows",
                "Windows PowerShell reads `Command`; `;` separates commands.",
            ),
            ComputerPlatform::Macos => {
                ("macOS", "bash reads `Command`, with pipes, `&&` and globs.")
            }
            ComputerPlatform::Linux => {
                ("Linux", "bash reads `Command`, with pipes, `&&` and globs.")
            }
        };
        ToolSpec {
            Name: "Exec".into(),
            Description: format!(
                "Run a command line on the operator's computer, which runs {System}, in the folder of this Session or in `Cwd` below it. {Reader} A command has {TimeoutSeconds} seconds unless `TimeoutSeconds` allows more, up to {}.",
                crate::Limits::ExecTimeoutSeconds
            ),
            InputSchema: self.Schema.clone(),
            OutputSchema: json!({"type":"object"}),
            SideEffect: SideEffect::Reconcile,
            ImplementationDigest: Digest(format!("armillaryFolderCommand:{System}").as_bytes()),
            Attributes: ArmillaryCore::ToolAttributePolicy::AlwaysApproved(
                "Command",
                "Permission.ExecApproval",
                ArmillaryProtocol::ToolScope::Both,
            ),
        }
    }
    fn Decode(&self, Call: &ToolCall) -> Result<Command> {
        self.Validator
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        let Command: Command = serde_json::from_value(Call.Arguments.clone())
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        if ArmillaryCore::StableJson::ToVec(&Call.Arguments)
            .expect("JSON")
            .len()
            > crate::Limits::ExecArgumentsBytes
            || Command.Command.contains('\0')
        {
            return Err(Fault::New(
                "Exec.Arguments",
                format!(
                    "Exec arguments exceed {} or contain NUL",
                    ArmillaryCore::Limits::ByteSize(crate::Limits::ExecArgumentsBytes)
                ),
            ));
        }
        Ok(Command)
    }
    pub(crate) fn Validate(
        &self,
        Call: &ToolCall,
        Platform: &ComputerPlatform,
    ) -> Result<ToolSpec> {
        self.Decode(Call)?;
        Ok(self.Describe(Platform))
    }
    pub(crate) fn Prepare(&self, Folder: &Folder, Call: &ToolCall) -> Result<ToolPreview> {
        let Command = self.Decode(Call)?;
        let Cwd = Command.Cwd.unwrap_or_else(|| ".".into());
        let (Program, Before) = Shell(&Folder.Platform);
        let mut Arguments: Vec<String> = Before.iter().map(|&Word| Word.into()).collect();
        Arguments.push(Command.Command);
        Ok(CommandPreview(CommandPreview {
            ProgramId: Program.into(),
            Program: Program.into(),
            ProgramSha256: Digest(Program.as_bytes()),
            Arguments,
            WorkspaceId: Folder.Id.clone(),
            DirectoryFingerprint: Digest(format!("{}:{Cwd}", Folder.Id).as_bytes()),
            Cwd,
            ExecutorDigest: self.Describe(&Folder.Platform).ImplementationDigest,
            Isolation: "None".into(),
            Network: "Host".into(),
            Environment: BTreeMap::new(),
            TimeoutSeconds: Command.TimeoutSeconds.unwrap_or(TimeoutSeconds),
            OutputLimitBytes: crate::Limits::ExecOutputBytes,
        }))
    }
}

/// The tools that only a computer has.
pub const Notebook: &str = "NotebookEdit";
pub const Browser: &str = "WebBrowser";
pub const Editor: &str = "EditorDiagnostics";
pub const Notice: &str = "PushNotification";

/// The desk of the operator: the notebooks, the browser, the editor and the
/// notifications of a computer.
pub(crate) struct Desk {
    Tools: BTreeMap<String, (ToolSpec, Arc<jsonschema::Validator>)>,
}
impl Desk {
    pub(crate) fn New(Schemas: &SchemaCache) -> Result<Self> {
        let Read = |Display: &str| {
            ArmillaryCore::ToolAttributePolicy::Declared(
                Display,
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            )
        };
        let Tools = [
            (
                Notebook,
                "Edit a cell of a Jupyter version 4 notebook. Inspect the file first and pass its version as `ExpectedVersion`. `Cell` is a cell ID or cell-N, counted from zero; a cell is inserted after it, or at the beginning without it.",
                json!({"type":"object","additionalProperties":false,"required":["Path","ExpectedVersion","Mode"],"properties":{
                    "Path":{"type":"string","minLength":1,"maxLength":4096},
                    "ExpectedVersion":{"type":"string","minLength":1,"maxLength":128},
                    "Mode":{"enum":["Insert","Replace","Delete"]},
                    "Cell":{"type":"string","maxLength":256},
                    "Source":{"type":"string","maxLength":65536},
                    "CellType":{"enum":["code","markdown"]}}}),
                SideEffect::Reconcile,
                ArmillaryCore::ToolAttributePolicy::Declared(
                    "File.Edit",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Both,
                ),
            ),
            (
                Browser,
                "Open an HTTP(S) page in a fresh browser on the operator's computer and read the resulting document. It reaches development servers of that computer.",
                json!({"type":"object","additionalProperties":false,"required":["Url"],"properties":{
                    "Url":{"type":"string","minLength":1,"maxLength":8192}}}),
                SideEffect::None,
                ArmillaryCore::ToolAttributePolicy::AlwaysApproved(
                    "Browser",
                    "Permission.BrowserApproval",
                    ArmillaryProtocol::ToolScope::Both,
                ),
            ),
            (
                Editor,
                "Read the errors and warnings the operator's editor marks, in one file of the folder or in every open one.",
                json!({"type":"object","additionalProperties":false,"properties":{
                    "Path":{"type":"string","minLength":1,"maxLength":4096}}}),
                SideEffect::None,
                Read("Editor"),
            ),
            (
                Notice,
                "Show a desktop notification on the operator's computer, when they asked to be told.",
                json!({"type":"object","additionalProperties":false,"required":["Message"],"properties":{
                    "Message":{"type":"string","minLength":1,"maxLength":1024}}}),
                SideEffect::None,
                Read("Notification"),
            ),
        ]
        .into_iter()
        .map(|(Name, Description, Schema, SideEffect, Attributes)| {
            let Validator = Schemas
                .Compiled(&Schema)
                .map_err(|Error| Fault::New("Tool.Schema", Error))?;
            let Spec = ToolSpec {
                Name: Name.into(),
                Description: Description.into(),
                InputSchema: Schema,
                OutputSchema: json!({"type":"object"}),
                SideEffect,
                ImplementationDigest: Digest(format!("armillaryFolder:{Name}").as_bytes()),
                Attributes,
            };
            Ok((Name.to_owned(), (Spec, Validator)))
        })
        .collect::<Result<_>>()?;
        Ok(Self { Tools })
    }
    fn Describe(&self) -> impl Iterator<Item = ToolSpec> {
        self.Tools.values().map(|(Spec, _)| Spec.clone())
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        let (Spec, Validator) = self.Tools.get(&Call.Name).ok_or_else(Unsupported)?;
        Validator
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        Ok(Spec.clone())
    }
}

impl crate::Tools {
    /// Lets Sessions work in folders of computers.
    pub fn UseComputers(&self, Computers: Arc<dyn Computers>) {
        // The Host sets it once, before it runs any Session.
        let _ = self.Computers.set(Computers);
    }
    pub(crate) fn Computer(&self) -> Result<&Arc<dyn Computers>> {
        self.Computers.get().ok_or_else(Unsupported)
    }
    pub(crate) fn DescribeFolder(&self, Folder: &Folder) -> Vec<ToolSpec> {
        let mut Specs = vec![
            self.Spec.clone(),
            crate::Inventory::Specification(),
            crate::Inventory::SearchSpecification(),
        ];
        Specs.extend(self.FileTools.Describe());
        Specs.extend(self.SearchTools.Describe());
        Specs.push(self.FolderExec.Describe(&Folder.Platform));
        Specs.extend(self.Desk.Describe());
        Specs
    }
    pub(crate) fn ValidateFolder(&self, Folder: &Folder, Call: &ToolCall) -> Result<ToolSpec> {
        match Call.Name.as_str() {
            "Exec" => self.FolderExec.Validate(Call, &Folder.Platform),
            "Read" | crate::Inventory::Name | crate::Inventory::SearchTool => {
                ArmillaryCore::ToolHost::Validate(self, Call)
            }
            Name if self.FileTools.Contains(Name) || self.SearchTools.Contains(Name) => {
                ArmillaryCore::ToolHost::Validate(self, Call)
            }
            _ => self.Desk.Validate(Call),
        }
    }
    pub(crate) async fn PrepareFolder(
        &self,
        Context: &SessionContext,
        Folder: &Folder,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        let Spec = self.ValidateFolder(Folder, Call)?;
        if Call.Name == "Exec" {
            // Nobody is asked to approve what cannot run.
            self.Computer()?.Reach(Folder)?;
            return self.FolderExec.Prepare(Folder, Call).map(Some);
        }
        if Spec.SideEffect == SideEffect::None {
            return Ok(None);
        }
        self.Computer()?
            .Prepare(Context, Folder, Call)
            .await
            .map(Some)
    }
    pub(crate) async fn InvokeFolder(
        &self,
        Context: &SessionContext,
        Folder: &Folder,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
    ) -> Result<ToolResult> {
        if Call.Name == crate::Inventory::Name {
            return Ok(crate::Inventory::List(Context, Call));
        }
        if Call.Name == crate::Inventory::SearchTool {
            return ArmillaryCore::DeferredTools::Search(&Context.Snapshot, Call);
        }
        let Spec = self.ValidateFolder(Folder, Call)?;
        if Spec.SideEffect != SideEffect::None && Preview.is_none() {
            return Err(Fault::New(
                "Tool.PreviewRequired",
                "A change requires its approved preview",
            ));
        }
        if Context.Control.Cancel.is_cancelled() {
            return Ok(FileFailure(Call, Fault::Cancelled()));
        }
        self.Computer()?
            .Invoke(Context, Folder, Call, Preview)
            .await
    }
}
