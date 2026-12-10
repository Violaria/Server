//! The tools of a Session that works in a folder of a computer. They have the
//! names, arguments and results of the Host's own file, search and command
//! tools; the computer runs them.
use crate::fileFailure;
use ArmillaryCore::{
    Fault, Result, Schemas::SchemaCache, SessionContext, ToolSpec, commandPreview, digest,
};
use ArmillaryProtocol::{
    CommandPreview, ComputerPlatform, Folder, SideEffect, ToolCall, ToolPreview, ToolResult,
};
use async_trait::async_trait;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

const TIMEOUT_SECONDS: u64 = 120;

/// Reaches the computers.
#[async_trait]
pub trait Computers: Send + Sync {
    /// Refuses a call that its computer cannot take now.
    fn reach(&self, folder: &Folder) -> Result<()>;
    /// The preview of a change, as the computer sees its files now.
    async fn prepare(
        &self,
        context: &SessionContext,
        folder: &Folder,
        call: &ToolCall,
    ) -> Result<ToolPreview>;
    /// Runs a call. An error means that a change may or may not have been made.
    async fn invoke(
        &self,
        context: &SessionContext,
        folder: &Folder,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
    ) -> Result<ToolResult>;
}

/// The refusal of something that only a directory of the Host has.
pub fn unsupported() -> Fault {
    Fault::new(
        "workspace.folder",
        "This is not available to a Session that works in a folder of a computer",
    )
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Command {
    command: String,
    cwd: Option<String>,
    timeoutSeconds: Option<u64>,
}

/// The shell that runs the commands of a computer, and what precedes the command.
fn shell(platform: &ComputerPlatform) -> (&'static str, &'static [&'static str]) {
    match platform {
        ComputerPlatform::Windows => ("powershell", &["-NoProfile", "-Command"]),
        ComputerPlatform::Macos | ComputerPlatform::Linux => ("bash", &["-c"]),
    }
}

/// `Exec` in a folder: a command line for the shell of the computer, run as its
/// operator.
pub(crate) struct Exec {
    validator: Arc<jsonschema::Validator>,
    schema: serde_json::Value,
}
impl Exec {
    pub(crate) fn new(schemas: &SchemaCache) -> Result<Self> {
        let schema = json!({"type":"object","additionalProperties":false,"required":["command"],"properties":{
            "command":{"type":"string","minLength":1,"maxLength":16384},
            "cwd":{"type":"string","minLength":1,"maxLength":4096},
            "timeoutSeconds":{"type":"integer","minimum":1,"maximum":crate::Limits::EXEC_TIMEOUT_SECONDS}}});
        Ok(Self {
            validator: schemas
                .compiled(&schema)
                .map_err(|error| Fault::new("tool.schema", error))?,
            schema,
        })
    }
    pub(crate) fn describe(&self, platform: &ComputerPlatform) -> ToolSpec {
        let (system, reader) = match platform {
            ComputerPlatform::Windows => (
                "Windows",
                "Windows PowerShell reads `command`; `;` separates commands.",
            ),
            ComputerPlatform::Macos => {
                ("macOS", "bash reads `command`, with pipes, `&&` and globs.")
            }
            ComputerPlatform::Linux => {
                ("Linux", "bash reads `command`, with pipes, `&&` and globs.")
            }
        };
        ToolSpec {
            name: "Exec".into(),
            description: format!(
                "Run a command line on the operator's computer, which runs {system}, in the folder of this Session or in `cwd` below it. {reader} A command has {TIMEOUT_SECONDS} seconds unless `timeoutSeconds` allows more, up to {}.",
                crate::Limits::EXEC_TIMEOUT_SECONDS
            ),
            inputSchema: self.schema.clone(),
            outputSchema: json!({"type":"object"}),
            sideEffect: SideEffect::Reconcile,
            implementationDigest: digest(format!("armillaryFolderCommand:{system}").as_bytes()),
            attributes: ArmillaryCore::ToolAttributePolicy::alwaysApproved(
                "command",
                "permission.execApproval",
                ArmillaryProtocol::ToolScope::Both,
            ),
        }
    }
    fn decode(&self, call: &ToolCall) -> Result<Command> {
        self.validator
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        let command: Command = serde_json::from_value(call.arguments.clone())
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        if ArmillaryCore::StableJson::toVec(&call.arguments)
            .expect("JSON")
            .len()
            > crate::Limits::EXEC_ARGUMENTS_BYTES
            || command.command.contains('\0')
        {
            return Err(Fault::new(
                "exec.arguments",
                format!(
                    "Exec arguments exceed {} or contain NUL",
                    ArmillaryCore::Limits::byteSize(crate::Limits::EXEC_ARGUMENTS_BYTES)
                ),
            ));
        }
        Ok(command)
    }
    pub(crate) fn validate(
        &self,
        call: &ToolCall,
        platform: &ComputerPlatform,
    ) -> Result<ToolSpec> {
        self.decode(call)?;
        Ok(self.describe(platform))
    }
    pub(crate) fn prepare(&self, folder: &Folder, call: &ToolCall) -> Result<ToolPreview> {
        let command = self.decode(call)?;
        let cwd = command.cwd.unwrap_or_else(|| ".".into());
        let (program, before) = shell(&folder.platform);
        let mut arguments: Vec<String> = before.iter().map(|&word| word.into()).collect();
        arguments.push(command.command);
        Ok(commandPreview(CommandPreview {
            programId: program.into(),
            program: program.into(),
            programSha256: digest(program.as_bytes()),
            arguments,
            workspaceId: folder.id.clone(),
            directoryFingerprint: digest(format!("{}:{cwd}", folder.id).as_bytes()),
            cwd,
            executorDigest: self.describe(&folder.platform).implementationDigest,
            isolation: "none".into(),
            network: "host".into(),
            environment: BTreeMap::new(),
            timeoutSeconds: command.timeoutSeconds.unwrap_or(TIMEOUT_SECONDS),
            outputLimitBytes: crate::Limits::EXEC_OUTPUT_BYTES,
        }))
    }
}

/// The tools that only a computer has.
pub const NOTEBOOK: &str = "NotebookEdit";
pub const BROWSER: &str = "WebBrowser";
pub const EDITOR: &str = "EditorDiagnostics";
pub const NOTICE: &str = "PushNotification";

/// The desk of the operator: the notebooks, the browser, the editor and the
/// notifications of a computer.
pub(crate) struct Desk {
    tools: BTreeMap<String, (ToolSpec, Arc<jsonschema::Validator>)>,
}
impl Desk {
    pub(crate) fn new(schemas: &SchemaCache) -> Result<Self> {
        let read = |display: &str| {
            ArmillaryCore::ToolAttributePolicy::declared(
                display,
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            )
        };
        let tools = [
            (
                NOTEBOOK,
                "Edit a cell of a Jupyter version 4 notebook. Inspect the file first and pass its version as `expectedVersion`. `cell` is a cell ID or cell-N, counted from zero; a cell is inserted after it, or at the beginning without it.",
                json!({"type":"object","additionalProperties":false,"required":["path","expectedVersion","mode"],"properties":{
                    "path":{"type":"string","minLength":1,"maxLength":4096},
                    "expectedVersion":{"type":"string","minLength":1,"maxLength":128},
                    "mode":{"enum":["insert","replace","delete"]},
                    "cell":{"type":"string","maxLength":256},
                    "source":{"type":"string","maxLength":65536},
                    "cellType":{"enum":["code","markdown"]}}}),
                SideEffect::Reconcile,
                ArmillaryCore::ToolAttributePolicy::declared(
                    "file.edit",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Both,
                ),
            ),
            (
                BROWSER,
                "Open an HTTP(S) page in a fresh browser on the operator's computer and read the resulting document. It reaches development servers of that computer.",
                json!({"type":"object","additionalProperties":false,"required":["url"],"properties":{
                    "url":{"type":"string","minLength":1,"maxLength":8192}}}),
                SideEffect::None,
                ArmillaryCore::ToolAttributePolicy::alwaysApproved(
                    "browser",
                    "permission.browserApproval",
                    ArmillaryProtocol::ToolScope::Both,
                ),
            ),
            (
                EDITOR,
                "Read the errors and warnings the operator's editor marks, in one file of the folder or in every open one.",
                json!({"type":"object","additionalProperties":false,"properties":{
                    "path":{"type":"string","minLength":1,"maxLength":4096}}}),
                SideEffect::None,
                read("editor"),
            ),
            (
                NOTICE,
                "Show a desktop notification on the operator's computer, when they asked to be told.",
                json!({"type":"object","additionalProperties":false,"required":["message"],"properties":{
                    "message":{"type":"string","minLength":1,"maxLength":1024}}}),
                SideEffect::None,
                read("notification"),
            ),
        ]
        .into_iter()
        .map(|(name, description, schema, sideEffect, attributes)| {
            let validator = schemas
                .compiled(&schema)
                .map_err(|error| Fault::new("tool.schema", error))?;
            let spec = ToolSpec {
                name: name.into(),
                description: description.into(),
                inputSchema: schema,
                outputSchema: json!({"type":"object"}),
                sideEffect,
                implementationDigest: digest(format!("armillaryFolder:{name}").as_bytes()),
                attributes,
            };
            Ok((name.to_owned(), (spec, validator)))
        })
        .collect::<Result<_>>()?;
        Ok(Self { tools })
    }
    fn describe(&self) -> impl Iterator<Item = ToolSpec> {
        self.tools.values().map(|(spec, _)| spec.clone())
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        let (spec, validator) = self.tools.get(&call.name).ok_or_else(unsupported)?;
        validator
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        Ok(spec.clone())
    }
}

impl crate::Tools {
    /// Lets Sessions work in folders of computers.
    pub fn useComputers(&self, computers: Arc<dyn Computers>) {
        // The Host sets it once, before it runs any Session.
        let _ = self.computers.set(computers);
    }
    pub(crate) fn computer(&self) -> Result<&Arc<dyn Computers>> {
        self.computers.get().ok_or_else(unsupported)
    }
    pub(crate) fn describeFolder(&self, folder: &Folder) -> Vec<ToolSpec> {
        let mut specs = vec![
            self.spec.clone(),
            crate::Inventory::specification(),
            crate::Inventory::searchSpecification(),
        ];
        specs.extend(self.fileTools.describe());
        specs.extend(self.searchTools.describe());
        specs.push(self.folderExec.describe(&folder.platform));
        specs.extend(self.desk.describe());
        specs
    }
    pub(crate) fn validateFolder(&self, folder: &Folder, call: &ToolCall) -> Result<ToolSpec> {
        match call.name.as_str() {
            "Exec" => self.folderExec.validate(call, &folder.platform),
            "Read" | crate::Inventory::NAME | crate::Inventory::SEARCH => {
                ArmillaryCore::ToolHost::validate(self, call)
            }
            name if self.fileTools.contains(name) || self.searchTools.contains(name) => {
                ArmillaryCore::ToolHost::validate(self, call)
            }
            _ => self.desk.validate(call),
        }
    }
    pub(crate) async fn prepareFolder(
        &self,
        context: &SessionContext,
        folder: &Folder,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        let spec = self.validateFolder(folder, call)?;
        if call.name == "Exec" {
            // Nobody is asked to approve what cannot run.
            self.computer()?.reach(folder)?;
            return self.folderExec.prepare(folder, call).map(Some);
        }
        if spec.sideEffect == SideEffect::None {
            return Ok(None);
        }
        self.computer()?
            .prepare(context, folder, call)
            .await
            .map(Some)
    }
    pub(crate) async fn invokeFolder(
        &self,
        context: &SessionContext,
        folder: &Folder,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
    ) -> Result<ToolResult> {
        if call.name == crate::Inventory::NAME {
            return Ok(crate::Inventory::list(context, call));
        }
        if call.name == crate::Inventory::SEARCH {
            return ArmillaryCore::DeferredTools::search(&context.snapshot, call);
        }
        let spec = self.validateFolder(folder, call)?;
        if spec.sideEffect != SideEffect::None && preview.is_none() {
            return Err(Fault::new(
                "tool.previewRequired",
                "A change requires its approved preview",
            ));
        }
        if context.control.cancel.is_cancelled() {
            return Ok(fileFailure(call, Fault::cancelled()));
        }
        self.computer()?
            .invoke(context, folder, call, preview)
            .await
    }
}
