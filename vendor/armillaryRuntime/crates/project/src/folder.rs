//! The tools of a Session that works in a folder of this computer. They have
//! the arguments and results of the Host's tools of the same names.
mod command;
mod history;
mod ledger;
mod search;
pub use ledger::{Entry, Ledger};

use armillaryProtocol::{
    ComputerFault, ComputerReply, FileChangePreview, FileChangeReceipt, FileToolPreview,
    FolderContext, ToolCall, ToolPreview, ToolResult,
};
use cap_std::{
    ambient_authority,
    fs::{Dir, File, OpenOptions},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    future::Future,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

const FILE_BYTES: usize = 131_072;
const READ_BYTES: u64 = 65_536;
const DEFAULT_READ_BYTES: u64 = 32_768;

pub(crate) type Outcome<T> = Result<T, ComputerFault>;

pub fn fault(code: &str, message: impl Into<String>) -> ComputerFault {
    ComputerFault {
        code: code.into(),
        message: message.into(),
        unknown: None,
    }
}
/// The instructions and skills of a folder; `config` holds the operator's own skills.
pub fn context(path: &Path, config: &Path) -> io::Result<FolderContext> {
    let mut project = crate::Project::open(path)?;
    project.loadSkills(config);
    let instructions = project.instructions().trim().to_owned();
    let skills = project.library.definitions();
    Ok(FolderContext {
        // The Host keeps 256 Ki characters.
        instructions: (!instructions.is_empty())
            .then(|| instructions.chars().take(262_144).collect()),
        skills: (!skills.is_empty()).then_some(skills),
    })
}
fn ioFault(error: impl std::fmt::Display) -> ComputerFault {
    fault("file.io", error.to_string())
}
fn conflict() -> ComputerFault {
    fault(
        "file.conflict",
        "File version changed; inspect it again before proposing a new change",
    )
}
fn arguments<T: serde::de::DeserializeOwned>(call: &ToolCall) -> Outcome<T> {
    serde_json::from_value(call.arguments.clone())
        .map_err(|error| fault("tool.invalidArguments", error.to_string()))
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn place(path: &str) -> Outcome<PathBuf> {
    crate::files::projectPath(path)
        .map_err(|_| fault("workspace.pathDenied", "Path must stay inside the folder"))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReadArguments {
    path: String,
    offset: Option<u64>,
    limit: Option<u64>,
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InspectArguments {
    path: String,
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WriteArguments {
    path: String,
    expectedVersion: String,
    content: String,
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EditArguments {
    path: String,
    expectedVersion: String,
    oldText: String,
    newText: String,
    #[serde(default)]
    replaceAll: bool,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct NotebookArguments {
    path: String,
    expectedVersion: String,
}

struct Plan {
    before: Option<String>,
    after: String,
    preview: FileChangePreview,
}

/// A folder of this computer.
pub struct Folder {
    root: PathBuf,
    directory: Arc<Dir>,
    history: Option<history::History>,
}
impl Folder {
    pub fn open(path: &Path) -> io::Result<Self> {
        let root = path.canonicalize()?;
        Ok(Self {
            directory: Arc::new(Dir::open_ambient_dir(&root, ambient_authority())?),
            root,
            history: None,
        })
    }
    /// Keeps what file changes replace under the state directory of the client.
    pub fn keeping(mut self, state: &Path) -> Self {
        self.history = Some(history::History::of(state, &self.root));
        self
    }
    /// The path that names this folder to the Host.
    pub fn path(&self) -> String {
        let path = self.root.to_string_lossy();
        // Windows canonical paths carry a prefix that programs do not expect.
        match path.strip_prefix(r"\\?\UNC\") {
            Some(share) => format!(r"\\{share}"),
            None => path.strip_prefix(r"\\?\").unwrap_or(&path).to_owned(),
        }
    }
    fn file(&self, path: &str) -> Outcome<File> {
        let path = place(path)?;
        let file = self
            .directory
            .open(&path)
            .map_err(|error| fault("workspace.pathDenied", error.to_string()))?;
        if !file.metadata().map_err(ioFault)?.is_file() {
            return Err(fault(
                "workspace.pathDenied",
                "Path must name a regular file",
            ));
        }
        Ok(file)
    }
    fn read(&self, call: &ToolCall) -> Outcome<Value> {
        let asked: ReadArguments = arguments(call)?;
        let offset = asked.offset.unwrap_or(0);
        let limit = asked.limit.unwrap_or(DEFAULT_READ_BYTES).min(READ_BYTES);
        let mut file = self.file(&asked.path)?;
        file.seek(SeekFrom::Start(offset)).map_err(ioFault)?;
        let mut bytes = Vec::new();
        file.take(limit + 1)
            .read_to_end(&mut bytes)
            .map_err(ioFault)?;
        let truncated = bytes.len() as u64 > limit;
        bytes.truncate(limit as usize);
        // A page that ends inside a character ends before it.
        if let Err(error) = std::str::from_utf8(&bytes)
            && error.error_len().is_none()
            && truncated
        {
            bytes.truncate(error.valid_up_to());
        }
        let text = String::from_utf8(bytes).map_err(|_| {
            fault(
                "tool.notText",
                "Read requires UTF-8 text; adjust offset to a character boundary",
            )
        })?;
        Ok(json!({"path":asked.path,"offset":offset,"text":text,"truncated":truncated}))
    }
    /// The text of a file to change, or nothing when there is none.
    fn text(&self, path: &str) -> Outcome<Option<String>> {
        let inside = place(path)?;
        match self.directory.symlink_metadata(&inside) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(fault("workspace.pathDenied", error.to_string())),
            Ok(metadata) if !metadata.is_file() => {
                return Err(fault(
                    "file.unsupported",
                    "File tools require a regular file",
                ));
            }
            Ok(_) => {}
        }
        let mut bytes = Vec::new();
        self.file(path)?
            .take(FILE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(ioFault)?;
        if bytes.len() > FILE_BYTES {
            return Err(fault("file.limit", "File content exceeds 128 KiB"));
        }
        let text = String::from_utf8(bytes)
            .map_err(|_| fault("file.notText", "File is not UTF-8 text"))?;
        checkText(&text)?;
        Ok(Some(text))
    }
    fn inspect(&self, call: &ToolCall) -> Outcome<Value> {
        let asked: InspectArguments = arguments(call)?;
        let text = self.text(&asked.path)?;
        let version = version(text.as_deref());
        let sha256 = text.as_deref().map(|text| digest(text.as_bytes()));
        let exists = text.is_some();
        let text = text.unwrap_or_default();
        Ok(
            json!({"path":asked.path,"exists":exists,"size":text.len().to_string(),"text":text,"version":version,"sha256":sha256.unwrap_or_default()}),
        )
    }
    fn plan(&self, call: &ToolCall) -> Outcome<Plan> {
        let (path, before, after, operation) = if call.name == "Write" {
            let asked: WriteArguments = arguments(call)?;
            let before = self.text(&asked.path)?;
            if version(before.as_deref()) != asked.expectedVersion {
                return Err(conflict());
            }
            let operation = if before.is_some() {
                "replace"
            } else {
                "create"
            };
            (asked.path, before, asked.content, operation)
        } else if call.name == "NotebookEdit" {
            let asked: NotebookArguments = arguments(call)?;
            let before = self.text(&asked.path)?.ok_or_else(conflict)?;
            if version(Some(&before)) != asked.expectedVersion {
                return Err(conflict());
            }
            let after = crate::notebook::edit(Path::new(&asked.path), &before, &call.arguments)
                .map_err(|error| fault("file.notebook", error.to_string()))?;
            (asked.path, Some(before), after, "edit")
        } else {
            let asked: EditArguments = arguments(call)?;
            let before = self.text(&asked.path)?.ok_or_else(conflict)?;
            if version(Some(&before)) != asked.expectedVersion {
                return Err(conflict());
            }
            let count = match asked.oldText.as_str() {
                "" => 0,
                old => before.matches(old).count(),
            };
            if count == 0 || (count > 1 && !asked.replaceAll) {
                return Err(fault(
                    "file.match",
                    format!(
                        "Edit requires exactly one match unless replaceAll is true; found {count}"
                    ),
                ));
            }
            let after = before.replace(&asked.oldText, &asked.newText);
            (asked.path, Some(before), after, "edit")
        };
        if after.len() > FILE_BYTES {
            return Err(fault("file.limit", "File content exceeds 128 KiB"));
        }
        checkText(&after)?;
        let old = before.as_deref().unwrap_or_default();
        Ok(Plan {
            preview: FileChangePreview {
                diff: unifiedDiff(&path, old, &after, before.is_some()),
                path,
                operation: operation.into(),
                beforeVersion: version(before.as_deref()),
                beforeSha256: before
                    .as_deref()
                    .map(|text| digest(text.as_bytes()))
                    .unwrap_or_default(),
                afterSha256: digest(after.as_bytes()),
                beforeSize: old.len().to_string(),
                afterSize: after.len().to_string(),
            },
            before,
            after,
        })
    }
    /// The preview of a file change.
    pub fn prepare(&self, call: &ToolCall) -> Outcome<ToolPreview> {
        match call.name.as_str() {
            "Write" | "Edit" | "NotebookEdit" => {
                self.plan(call).map(|plan| filePreview(plan.preview))
            }
            _ => Err(fault("tool.unknown", "This tool has no preview")),
        }
    }
    fn change(&self, call: &ToolCall, preview: &ToolPreview) -> Outcome<ToolResult> {
        let plan = self.plan(call)?;
        if &filePreview(plan.preview.clone()) != preview {
            return Err(conflict());
        }
        let path = place(&plan.preview.path)?;
        let outcome = if plan.before.as_ref() == Some(&plan.after) {
            "unchanged"
        } else {
            let kept = self
                .history
                .as_ref()
                .map(|history| {
                    history.keep(
                        &call.id,
                        &plan.preview.path,
                        plan.before.as_deref(),
                        &plan.after,
                    )
                })
                .transpose()
                .map_err(ioFault)?;
            if let Err(error) = self.store(&path, plan.before.is_some(), &plan.after) {
                if let Some(kept) = kept {
                    // The change was not made; its own error is the one to report.
                    let _ = std::fs::remove_file(kept);
                }
                return Err(error);
            }
            "applied"
        };
        let change = plan.preview;
        let mut result = answer(
            call,
            json!({"path":change.path,"version":change.afterSha256,"sha256":change.afterSha256,"size":change.afterSize,"outcome":outcome}),
        );
        result.receipt = Some(
            FileChangeReceipt {
                preview: preview.clone(),
                afterVersion: change.afterSha256,
                outcome: outcome.into(),
            }
            .into(),
        );
        Ok(result)
    }
    /// Writes a file whole: a new one only where there is none.
    fn store(&self, path: &Path, exists: bool, text: &str) -> Outcome<()> {
        let name = path.file_name().ok_or_else(conflict)?;
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        if !exists {
            self.directory.create_dir_all(parent).map_err(ioFault)?;
        }
        let directory = self.directory.open_dir(parent).map_err(ioFault)?;
        let stage = format!(".armillary-{}.tmp", uuid::Uuid::new_v4());
        let target = if exists {
            Path::new(&stage)
        } else {
            Path::new(name)
        };
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        let mut file = directory.open_with(target, &options).map_err(|error| {
            if !exists && error.kind() == io::ErrorKind::AlreadyExists {
                conflict()
            } else {
                ioFault(error)
            }
        })?;
        let written = (|| {
            if exists {
                file.set_permissions(directory.metadata(name)?.permissions())?;
            }
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
            drop(file);
            if exists {
                directory.rename(&stage, &directory, name)?;
            }
            Ok::<_, io::Error>(())
        })();
        written.map_err(|error| {
            // What could not be completed is taken away; the first error is the one to report.
            let _ = directory.remove_file(target);
            ioFault(error)
        })
    }
    /// Runs a call. `cancelled` completes when the call is no longer wanted.
    pub async fn invoke(
        self: Arc<Self>,
        call: ToolCall,
        preview: Option<ToolPreview>,
        cancelled: impl Future<Output = ()> + Send,
    ) -> ComputerReply {
        let outcome = match (call.name.as_str(), preview) {
            ("Exec", Some(preview)) => command::run(&self.root, &call, &preview, cancelled).await,
            (name @ ("Read" | "InspectFile" | "Glob" | "Grep"), None) => {
                let name = name.to_owned();
                self.blocking(move |folder| {
                    let content = match name.as_str() {
                        "Read" => folder.read(&call)?,
                        "InspectFile" => folder.inspect(&call)?,
                        _ => search::search(&folder.directory, &call)?,
                    };
                    Ok(answer(&call, content))
                })
                .await
            }
            ("Write" | "Edit" | "NotebookEdit", Some(preview)) => {
                self.blocking(move |folder| folder.change(&call, &preview))
                    .await
            }
            ("WebBrowser", None) => desk(&call, crate::desktop::read(&call.arguments).await),
            ("PushNotification", None) => desk(&call, crate::desktop::told(&call.arguments).await),
            ("Exec" | "Write" | "Edit" | "NotebookEdit", None) => Err(fault(
                "tool.previewRequired",
                "A change requires its approved preview",
            )),
            (name, _) => Err(fault("tool.unknown", format!("Unknown tool: {name}"))),
        };
        reply(outcome)
    }
    async fn blocking(
        self: Arc<Self>,
        work: impl FnOnce(&Self) -> Outcome<ToolResult> + Send + 'static,
    ) -> Outcome<ToolResult> {
        tokio::task::spawn_blocking(move || work(&self))
            .await
            .map_err(|error| fault("tool.join", error.to_string()))?
    }
}

fn desk(call: &ToolCall, outcome: io::Result<Value>) -> Outcome<ToolResult> {
    outcome
        .map(|content| answer(call, content))
        .map_err(|error| fault("tool.failed", error.to_string()))
}
pub fn reply(outcome: Outcome<ToolResult>) -> ComputerReply {
    let (result, fault) = match outcome {
        Ok(result) => (Some(result), None),
        Err(fault) => (None, Some(fault)),
    };
    ComputerReply {
        context: None,
        preview: None,
        result,
        fault,
    }
}
pub fn answer(call: &ToolCall, content: Value) -> ToolResult {
    ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content,
        isError: false,
        artifacts: vec![],
        receipt: None,
    }
}
fn version(text: Option<&str>) -> String {
    text.map_or_else(|| "missing".into(), |text| digest(text.as_bytes()))
}
fn checkText(text: &str) -> Outcome<()> {
    if text
        .chars()
        .any(|character| character.is_control() && !['\n', '\r', '\t'].contains(&character))
    {
        return Err(fault(
            "file.notText",
            "File tools accept UTF-8 text without binary control characters",
        ));
    }
    Ok(())
}
fn filePreview(change: FileChangePreview) -> ToolPreview {
    let fields: BTreeMap<String, Value> =
        serde_json::from_value(json!(change)).expect("A preview is an object");
    ToolPreview::FileChange(FileToolPreview {
        kind: "fileChange".into(),
        digest: digest(&serde_json::to_vec(&fields).expect("JSON")),
        fileChange: change,
    })
}
fn unifiedDiff(path: &str, before: &str, after: &str, existed: bool) -> String {
    if existed && before == after {
        return String::new();
    }
    let old: Vec<_> = before.split_inclusive('\n').collect();
    let new: Vec<_> = after.split_inclusive('\n').collect();
    let prefix = old
        .iter()
        .zip(&new)
        .take_while(|(oldLine, newLine)| oldLine == newLine)
        .count();
    let suffix = old[prefix..]
        .iter()
        .rev()
        .zip(new[prefix..].iter().rev())
        .take_while(|(oldLine, newLine)| oldLine == newLine)
        .count();
    let start = prefix.saturating_sub(3);
    let oldEnd = (old.len() - suffix + 3).min(old.len());
    let newEnd = (new.len() - suffix + 3).min(new.len());
    let oldCount = oldEnd - start;
    let newCount = newEnd - start;
    let mut out = format!(
        "--- {}\n+++ b/{path}\n@@ -{},{} +{},{} @@\n",
        if existed {
            format!("a/{path}")
        } else {
            "/dev/null".into()
        },
        if oldCount == 0 { start } else { start + 1 },
        oldCount,
        if newCount == 0 { start } else { start + 1 },
        newCount
    );
    let mut line = |prefix: char, text: &str| {
        out.push(prefix);
        out.push_str(text);
        if !text.ends_with('\n') {
            out.push_str("\n\\ No newline at end of file\n");
        }
    };
    for text in &old[start..prefix] {
        line(' ', text);
    }
    for text in &old[prefix..old.len() - suffix] {
        line('-', text);
    }
    for text in &new[prefix..new.len() - suffix] {
        line('+', text);
    }
    for text in &old[old.len() - suffix..oldEnd] {
        line(' ', text);
    }
    out
}
