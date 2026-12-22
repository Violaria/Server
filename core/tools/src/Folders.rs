//! The tools of a Session that works in a folder of a device. They have the
//! names, arguments and results of the Host's own file, search and command
//! tools; the device runs them.
use crate::FileFailure;
use ArmillaryProtocol::{
    CommandPreview, DevicePlatform, Folder, SideEffect, ToolCall, ToolPreview, ToolResult,
};
use ArmillaryServerPorts::{
    CommandPreview, Digest, Fault, Result, Schemas::SchemaCache, SessionContext, ToolSpec,
};
use async_trait::async_trait;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

const TimeoutSeconds: u64 = 120;

/// Reaches the devices.
#[async_trait]
pub trait Devices: Send + Sync {
    /// Refuses a call that its device cannot take now.
    fn Reach(&self, Folder: &Folder) -> Result<()>;
    /// Refuses a change in a folder that is mounted read-only now, on the
    /// device or on the Host.
    async fn Writable(&self, Folder: &Folder) -> Result<()>;
    /// The preview of a change, as the device sees its files now.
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

/// The refusal of a change in a folder mounted read-only.
pub fn ReadOnly(Folder: &Folder) -> Fault {
    Fault::New(
        "Workspace.ReadOnly",
        format!("{} is mounted read-only", Folder.Path),
    )
}

/// Whether Sessions may only read in a folder.
fn ReadsOnly(Folder: &Folder) -> bool {
    Folder.Mode == Some(ArmillaryProtocol::FolderMode::ReadOnly)
}

/// The refusal of something that only a directory of the Host has.
pub fn Unsupported() -> Fault {
    Fault::New(
        "Workspace.Folder",
        "This is not available to a Session that works in a folder of a device",
    )
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    Command: String,
    Cwd: Option<String>,
    TimeoutSeconds: Option<u64>,
    #[serde(default)]
    Background: bool,
    YieldSeconds: Option<u64>,
}

/// How long a background command may run unless it asks for less.
const BackgroundSeconds: u64 = 14_400;
/// The longest a background command may run.
const MaxBackgroundSeconds: u64 = 86_400;

/// The shell that runs the commands of a device, and what precedes the command.
fn Shell(Platform: &DevicePlatform) -> (&'static str, &'static [&'static str]) {
    match Platform {
        DevicePlatform::Windows => ("powershell", &["-NoProfile", "-Command"]),
        DevicePlatform::Macos | DevicePlatform::Linux => ("bash", &["-c"]),
    }
}

/// `Exec` in a folder: a command line for the shell of the device, run as its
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
            "TimeoutSeconds":{"type":"integer","minimum":1,"maximum":MaxBackgroundSeconds},
            "Background":{"type":"boolean"},
            "YieldSeconds":{"type":"integer","minimum":0,"maximum":60}}});
        Ok(Self {
            Validator: Schemas
                .Compiled(&Schema)
                .map_err(|Error| Fault::New("Tool.Schema", Error))?,
            Schema,
        })
    }
    pub(crate) fn Describe(&self, Platform: &DevicePlatform) -> ToolSpec {
        let (System, Reader) = match Platform {
            DevicePlatform::Windows => (
                "Windows",
                "Windows PowerShell reads `Command`; `;` separates commands.",
            ),
            DevicePlatform::Macos => ("macOS", "bash reads `Command`, with pipes, `&&` and globs."),
            DevicePlatform::Linux => ("Linux", "bash reads `Command`, with pipes, `&&` and globs."),
        };
        ToolSpec {
            Freeform: None,
            Name: "Exec".into(),
            Description: format!(
                "Run a command line on the operator's device, which runs {System}, in the folder of this Session or in `Cwd` below it. {Reader} A command has {TimeoutSeconds} seconds unless `TimeoutSeconds` allows more, up to {}. With `Background` true the command keeps running, such as a development server or a long build: the answer comes after `YieldSeconds` (default 10) or when its output pauses, with the `Process` ID and the output so far; read, write and stop it with the Process tool. A background command runs up to {BackgroundSeconds} seconds unless `TimeoutSeconds` says otherwise.",
                crate::Limits::ExecTimeoutSeconds
            ),
            InputSchema: self.Schema.clone(),
            OutputSchema: json!({"type":"object"}),
            SideEffect: SideEffect::Reconcile,
            ImplementationDigest: Digest(format!("armillaryFolderCommand:{System}").as_bytes()),
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::AlwaysApproved(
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
        if !Command.Background && Command.YieldSeconds.is_some() {
            return Err(Fault::New(
                "Tool.InvalidArguments",
                "YieldSeconds applies to a command with Background true",
            ));
        }
        if !Command.Background
            && Command
                .TimeoutSeconds
                .is_some_and(|Seconds| Seconds > crate::Limits::ExecTimeoutSeconds)
        {
            return Err(Fault::New(
                "Tool.InvalidArguments",
                format!(
                    "TimeoutSeconds is at most {} unless Background is true",
                    crate::Limits::ExecTimeoutSeconds
                ),
            ));
        }
        if ArmillaryServerPorts::StableJson::ToVec(&Call.Arguments)
            .expect("JSON")
            .len()
            > crate::Limits::ExecArgumentsBytes
            || Command.Command.contains('\0')
        {
            return Err(Fault::New(
                "Exec.Arguments",
                format!(
                    "Exec arguments exceed {} or contain NUL",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::ExecArgumentsBytes)
                ),
            ));
        }
        Ok(Command)
    }
    pub(crate) fn Validate(&self, Call: &ToolCall, Platform: &DevicePlatform) -> Result<ToolSpec> {
        self.Decode(Call)?;
        Ok(self.Describe(Platform))
    }
    pub(crate) fn Prepare(&self, Folder: &Folder, Call: &ToolCall) -> Result<ToolPreview> {
        let Command = self.Decode(Call)?;
        let Cwd = match Command.Cwd {
            Some(Explicit) => Explicit,
            // Relative commands start in the selected workspace.
            None => ".".into(),
        };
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
            TimeoutSeconds: match (Command.TimeoutSeconds, Command.Background) {
                (Some(Explicit), _) => Explicit,
                (None, true) => BackgroundSeconds,
                // A per-command timeout overrides the workspace policy.
                (None, false) => TimeoutSeconds,
            },
            OutputLimitBytes: crate::Limits::ExecOutputBytes,
        }))
    }
}

/// The tools that only a device has.
pub const Notebook: &str = "NotebookEdit";
pub const Browser: &str = "WebBrowser";
pub const Editor: &str = "EditorDiagnostics";
pub const Notice: &str = "PushNotification";
pub const Process: &str = "Process";
/// Every tool that only a device has.
pub const DeviceOnly: [&str; 5] = [Notebook, Browser, Editor, Notice, Process];

/// The desk of the operator: the notebooks, the browser, the editor and the
/// notifications of a device.
pub(crate) struct Desk {
    Tools: BTreeMap<String, (ToolSpec, Arc<jsonschema::Validator>)>,
}
impl Desk {
    pub(crate) fn New(Schemas: &SchemaCache) -> Result<Self> {
        let Read = |Display: &str| {
            ArmillaryServerPorts::ToolAttributePolicy::Declared(
                Display,
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            )
        };
        let Tools = [
            (
                Notebook,
                "Edit a cell of a Jupyter version 4 notebook. `ExpectedVersion`, from InspectFile, makes the edit fail when the file changed since. `Cell` is a cell ID or cell-N, counted from zero; a cell is inserted after it, or at the beginning without it.",
                json!({"type":"object","additionalProperties":false,"required":["Path","Mode"],"properties":{
                    "Path":{"type":"string","minLength":1,"maxLength":4096},
                    "ExpectedVersion":{"type":"string","minLength":1,"maxLength":128},
                    "Mode":{"enum":["Insert","Replace","Delete"]},
                    "Cell":{"type":"string","maxLength":256},
                    "Source":{"type":"string","maxLength":65536},
                    "CellType":{"enum":["code","markdown"]}}}),
                SideEffect::Reconcile,
                ArmillaryServerPorts::ToolAttributePolicy::Declared(
                    "File.Edit",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Both,
                ),
            ),
            (
                Browser,
                "Open an HTTP(S) page in a fresh browser on the operator's device and read the resulting document. It reaches development servers of that device.",
                json!({"type":"object","additionalProperties":false,"required":["Url"],"properties":{
                    "Url":{"type":"string","minLength":1,"maxLength":8192}}}),
                SideEffect::None,
                ArmillaryServerPorts::ToolAttributePolicy::AlwaysApproved(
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
                Process,
                "Read the new output of a command that Exec started in the background, write to its input, or stop it. The answer comes when the command ends, when its output pauses, or after `WaitSeconds` (default 5, or 2 after `Input` or `Stop`; up to 60). `Input` is written as given: end a line with \\n. `Stop` ends the command and the processes it started.",
                json!({"type":"object","additionalProperties":false,"required":["Process"],"properties":{
                    "Process":{"type":"string","minLength":1,"maxLength":64},
                    "Input":{"type":"string","maxLength":65536},
                    "Stop":{"type":"boolean"},
                    "WaitSeconds":{"type":"integer","minimum":0,"maximum":60}}}),
                SideEffect::None,
                Read("Process"),
            ),
            (
                Notice,
                "Show a desktop notification on the operator's device, when they asked to be told.",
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
                Freeform: None,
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
    /// Lets Sessions work in folders of devices.
    pub fn UseDevices(&self, Devices: Arc<dyn Devices>) {
        // The Host sets it once, before it runs any Session.
        self.Devices.get_or_init(|| Devices);
    }
    pub(crate) fn Device(&self) -> Result<&Arc<dyn Devices>> {
        self.Devices.get().ok_or_else(Unsupported)
    }
    pub(crate) fn DescribeFolder(&self, Folder: &Folder) -> Vec<ToolSpec> {
        let mut Specs = vec![
            self.Spec.clone(),
            crate::Inventory::Specification(),
            crate::Inventory::SearchSpecification(),
        ];
        // A read-only mount offers no tool that changes its files or runs a command.
        let Reads = ReadsOnly(Folder);
        Specs.extend(
            self.FileTools
                .Describe()
                .into_iter()
                .filter(|Spec| !Reads || Spec.SideEffect == SideEffect::None),
        );
        Specs.extend(self.SearchTools.Describe());
        if !Reads {
            Specs.push(self.FolderExec.Describe(&Folder.Platform));
        }
        Specs.extend(self.Desk.Describe());
        Specs
    }
    pub(crate) fn ValidateFolder(&self, Folder: &Folder, Call: &ToolCall) -> Result<ToolSpec> {
        match Call.Name.as_str() {
            "Exec" => self.FolderExec.Validate(Call, &Folder.Platform),
            "Read" | crate::Inventory::Name | crate::Inventory::SearchTool => {
                ArmillaryServerPorts::ToolHost::Validate(self, Call)
            }
            Name if self.FileTools.Contains(Name) || self.SearchTools.Contains(Name) => {
                ArmillaryServerPorts::ToolHost::Validate(self, Call)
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
        if self.Changes(Call, &Spec) {
            self.Device()?.Writable(Folder).await?;
        }
        if Call.Name == "Exec" {
            // Nobody is asked to approve what cannot run.
            self.Device()?.Reach(Folder)?;
            return self.FolderExec.Prepare(Folder, Call).map(Some);
        }
        if Spec.SideEffect == SideEffect::None {
            return Ok(None);
        }
        self.Device()?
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
            return ArmillaryServerPorts::DeferredTools::Search(&Context.Snapshot, Call);
        }
        let Spec = self.ValidateFolder(Folder, Call)?;
        if Spec.SideEffect != SideEffect::None && Preview.is_none() {
            return Err(Fault::New(
                "Tool.PreviewRequired",
                "A change requires its approved preview",
            ));
        }
        if self.Changes(Call, &Spec) {
            self.Device()?.Writable(Folder).await?;
        }
        if Context.Control.Cancel.is_cancelled() {
            return Ok(FileFailure(Call, Fault::Cancelled()));
        }
        self.Device()?.Invoke(Context, Folder, Call, Preview).await
    }
    /// Whether a call changes the files of its folder or runs a command there.
    fn Changes(&self, Call: &ToolCall, Spec: &ToolSpec) -> bool {
        Call.Name == "Exec"
            || (self.FileTools.Contains(&Call.Name) && Spec.SideEffect != SideEffect::None)
    }
}
