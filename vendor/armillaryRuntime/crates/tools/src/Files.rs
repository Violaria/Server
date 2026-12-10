//! Versioned text files. Directory locks coordinate Armillary Hosts; ordinary
//! editors do not participate. POSIX rename is atomic replacement, not content CAS.
use super::Workspace;
use ArmillaryCore::{
    Control, Fault, Result, ToolSpec, digest, filePreview, Schemas::SchemaCache, validatePreview,
};
use ArmillaryProtocol::{FileChangePreview, FileChangeReceipt, SideEffect, ToolCall, ToolPreview};
use rustix::fs::{Mode, OFlags, ResolveFlags};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{File, Metadata},
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::{Component, Path},
    sync::Arc,
};

pub const MAX_FILE_BYTES: usize = 131_072;
const MAX_ARGUMENT_BYTES: usize = 262_144;

#[derive(Default)]
pub(crate) struct FileTools {
    entries: BTreeMap<String, (ToolSpec, Arc<jsonschema::Validator>)>,
}
impl FileTools {
    pub fn new(descriptions: BTreeMap<String, String>, schemas: &SchemaCache) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for (name, description) in descriptions {
            if !["InspectFile", "Write", "Edit"].contains(&name.as_str())
                || description.trim().is_empty()
            {
                return Err(Fault::new(
                    "tool.config",
                    "File tools require a known name and an explicit description",
                ));
            }
            let mut properties = json!({"path":{"type":"string","minLength":1,"maxLength":4096}});
            let mut required = vec!["path"];
            if name != "InspectFile" {
                properties["expectedVersion"] = json!({"type":"string","pattern":if name=="Write" {"^(missing|[0-9a-f]{64})$"} else {"^[0-9a-f]{64}$"}});
                required.push("expectedVersion");
            }
            if name == "Write" {
                properties["content"] = json!({"type":"string","maxLength":MAX_FILE_BYTES});
                required.push("content");
            } else if name == "Edit" {
                properties["oldText"] =
                    json!({"type":"string","minLength":1,"maxLength":MAX_FILE_BYTES});
                properties["newText"] = json!({"type":"string","maxLength":MAX_FILE_BYTES});
                properties["replaceAll"] = json!({"type":"boolean"});
                required.extend(["oldText", "newText"]);
            }
            let schema = json!({"type":"object","properties":properties,"required":required,"additionalProperties":false});
            let validator = schemas
                .compiled(&schema)
                .map_err(|error| Fault::new("tool.schema", error))?;
            let spec = ToolSpec {
                name: name.clone(),
                description,
                inputSchema: schema,
                outputSchema: json!({"type":"object"}),
                sideEffect: if name == "InspectFile" {
                    SideEffect::None
                } else {
                    SideEffect::Reconcile
                },
                implementationDigest: "armillaryFiles".into(),
                attributes: match name.as_str() {
                    "Write" => ArmillaryCore::ToolAttributePolicy::declared(
                        "file.write",
                        ArmillaryProtocol::ToolApprovalKind::Effect,
                        ArmillaryProtocol::ToolScope::Both,
                    ),
                    "Edit" => ArmillaryCore::ToolAttributePolicy::declared(
                        "file.edit",
                        ArmillaryProtocol::ToolApprovalKind::Effect,
                        ArmillaryProtocol::ToolScope::Both,
                    ),
                    _ => ArmillaryCore::ToolAttributePolicy::declared(
                        "file.inspect",
                        ArmillaryProtocol::ToolApprovalKind::Never,
                        ArmillaryProtocol::ToolScope::Both,
                    ),
                },
            };
            entries.insert(name, (spec, validator));
        }
        Ok(Self { entries })
    }
    pub fn contains(&self, name: &str) -> bool {
        self.entries.contains_key(name)
    }
    pub fn describe(&self) -> Vec<ToolSpec> {
        self.entries
            .values()
            .map(|(spec, _)| spec.clone())
            .collect()
    }
    pub fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        let (spec, validator) = self
            .entries
            .get(&call.name)
            .ok_or_else(|| Fault::new("tool.unknown", "File tool is not configured"))?;
        validator
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        if ArmillaryCore::StableJson::toVec(&call.arguments)
            .expect("JSON")
            .len()
            > MAX_ARGUMENT_BYTES
        {
            return Err(Fault::new(
                "file.limit",
                format!(
                    "Encoded file arguments exceed {}",
                    ArmillaryCore::Limits::byteSize(MAX_ARGUMENT_BYTES)
                ),
            ));
        }
        Ok(spec.clone())
    }
}

// POSIX ACL is the sole supported extended attribute. Linux bounds the entire
// xattr list and each value to 64 KiB; keep allocation bounded under races.
fn accessAcl(file: &File) -> Result<Option<Vec<u8>>> {
    let mut names = vec![0; 65_536];
    let length = rustix::fs::flistxattr(file, names.as_mut_slice()).map_err(ioError)?;
    let mut acl = None;
    for name in names[..length]
        .split(|byte| *byte == 0)
        .filter(|segment| !segment.is_empty())
    {
        if name != b"system.posix_acl_access" {
            return Err(Fault::new(
                "file.metadataUnsupported",
                "Only POSIX access ACL metadata is supported for mutation",
            ));
        }
        let mut value = vec![0; 65_536];
        let length = rustix::fs::fgetxattr(file, "system.posix_acl_access", value.as_mut_slice())
            .map_err(ioError)?;
        value.truncate(length);
        acl = Some(value);
    }
    Ok(acl)
}

struct Snapshot {
    text: String,
    version: String,
    sha256: String,
    metadata: Option<Metadata>,
    acl: Option<Vec<u8>>,
}
impl Snapshot {
    fn missing() -> Self {
        Self {
            text: String::new(),
            version: "missing".into(),
            sha256: String::new(),
            metadata: None,
            acl: None,
        }
    }
    fn value(&self, path: &str) -> Value {
        json!({"path":path,"exists":self.metadata.is_some(),"text":self.text,"version":self.version,"sha256":self.sha256,"size":self.text.len().to_string()})
    }
}
struct Parent {
    directory: File,
    name: String,
}
struct Plan {
    before: Snapshot,
    after: String,
    preview: ToolPreview,
}

fn ioError(error: impl std::fmt::Display) -> Fault {
    Fault::new("file.io", error.to_string())
}
fn conflict() -> Fault {
    Fault::new(
        "file.conflict",
        "File version changed; inspect it again before proposing a new change",
    )
}
fn checkText(text: &str) -> Result<()> {
    if text.len() > MAX_FILE_BYTES {
        return Err(Fault::new(
            "file.limit",
            format!(
                "File content exceeds {}",
                ArmillaryCore::Limits::byteSize(MAX_FILE_BYTES)
            ),
        ));
    }
    if text
        .chars()
        .any(|character| character.is_control() && !['\n', '\r', '\t'].contains(&character))
    {
        return Err(Fault::new(
            "file.notText",
            "File tools accept UTF-8 text without binary control characters",
        ));
    }
    Ok(())
}
fn metadataKey(metadata: &Metadata) -> Value {
    json!([
        metadata.dev().to_string(),
        metadata.ino().to_string(),
        metadata.len().to_string(),
        metadata.mtime().to_string(),
        metadata.mtime_nsec().to_string(),
        metadata.ctime().to_string(),
        metadata.ctime_nsec().to_string(),
        metadata.mode(),
        metadata.uid(),
        metadata.gid(),
        metadata.nlink().to_string()
    ])
}

impl Workspace {
    fn fileParent(&self, relative: &str) -> Result<Parent> {
        let path = Path::new(relative);
        if relative.is_empty()
            || relative
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
            || relative.chars().any(char::is_control)
            || path
                .components()
                .any(|components| !matches!(components, Component::Normal(_)))
        {
            return Err(Fault::new(
                "workspace.pathDenied",
                "File path must be a clean relative path",
            ));
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Fault::new("workspace.pathDenied", "File name is invalid"))?
            .to_owned();
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            // A bare file name lives in the workspace directory itself.
            .unwrap_or(Path::new("."));
        let directory = rustix::fs::openat2(
            self.directory.as_ref(),
            parent,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS,
        )
        .map(File::from)
        .map_err(|_| {
            Fault::new(
                "workspace.pathDenied",
                "Parent directory is missing or is not an authorized ordinary directory",
            )
        })?;
        Ok(Parent { directory, name })
    }
    pub(crate) fn inspectFile(&self, relative: &str) -> Result<Value> {
        let parent = self.fileParent(relative)?;
        Ok(parent.snapshot(false)?.value(relative))
    }
    pub(crate) fn prepareFile(&self, call: &ToolCall) -> Result<ToolPreview> {
        let mutation = Mutation::decode(call)?;
        self.fileParent(mutation.path())?
            .plan(&mutation)
            .map(|plan| plan.preview)
    }
    pub(crate) fn applyFile(
        &self,
        call: &ToolCall,
        preview: &ToolPreview,
        control: &Control,
    ) -> std::result::Result<FileChangeReceipt, MutationError> {
        self.applyFileInner(call, preview, control, || Ok(()))
    }
    fn applyFileInner(
        &self,
        call: &ToolCall,
        preview: &ToolPreview,
        control: &Control,
        afterRename: impl FnOnce() -> Result<()>,
    ) -> std::result::Result<FileChangeReceipt, MutationError> {
        use MutationError::{Known, Unknown};
        validatePreview(preview).map_err(Known)?;
        let mutation = Mutation::decode(call).map_err(Known)?;
        let path = mutation.path();
        let parent = self.fileParent(path).map_err(Known)?;
        let _lease = self.mutationLease().map_err(Known)?;
        if control.cancel.is_cancelled() {
            return Err(Known(Fault::cancelled()));
        }
        let plan = parent.plan(&mutation).map_err(Known)?;
        if &plan.preview != preview {
            return Err(Known(conflict()));
        }
        if plan.before.metadata.is_some() && plan.before.text == plan.after {
            return Ok(FileChangeReceipt {
                preview: preview.clone(),
                afterVersion: plan.before.version,
                outcome: "unchanged".into(),
            });
        }
        let mut temporary = Temporary::new(&parent.directory).map_err(Known)?;
        temporary
            .file
            .write_all(plan.after.as_bytes())
            .map_err(|error| Known(ioError(error)))?;
        if let Some(metadata) = &plan.before.metadata {
            rustix::fs::fchown(
                &temporary.file,
                None,
                Some(rustix::process::Gid::from_raw(metadata.gid())),
            )
            .map_err(|error| Known(ioError(error)))?;
            rustix::fs::fchmod(
                &temporary.file,
                Mode::from_bits_truncate(metadata.mode() & 0o777),
            )
            .map_err(|error| Known(ioError(error)))?;
        }
        if plan.before.metadata.is_some() {
            // Replace inherited directory ACL with the exact existing access ACL.
            // Never silently add grants from the parent or drop existing grants.
            if let Some(acl) = &plan.before.acl {
                rustix::fs::fsetxattr(
                    &temporary.file,
                    "system.posix_acl_access",
                    acl,
                    rustix::fs::XattrFlags::empty(),
                )
                .map_err(|error| Known(ioError(error)))?;
            } else {
                match rustix::fs::fremovexattr(&temporary.file, "system.posix_acl_access") {
                    Ok(()) | Err(rustix::io::Errno::NODATA) | Err(rustix::io::Errno::NOTSUP) => {}
                    Err(error) => return Err(Known(ioError(error))),
                }
            }
        }
        temporary
            .file
            .sync_all()
            .map_err(|error| Known(ioError(error)))?;
        // This check catches changes during staging. External writers that do not
        // participate in flock still have a check/rename race; see the contract.
        if parent.snapshot(true).map_err(Known)?.version != plan.before.version {
            return Err(Known(conflict()));
        }
        let currentParent = self.fileParent(path).map_err(Known)?;
        let originalMeta = parent
            .directory
            .metadata()
            .map_err(|error| Known(ioError(error)))?;
        let currentMeta = currentParent
            .directory
            .metadata()
            .map_err(|error| Known(ioError(error)))?;
        if (originalMeta.dev(), originalMeta.ino()) != (currentMeta.dev(), currentMeta.ino()) {
            return Err(Known(conflict()));
        }
        if control.cancel.is_cancelled() {
            return Err(Known(Fault::cancelled()));
        }
        let flags = if plan.before.metadata.is_none() {
            rustix::fs::RenameFlags::NOREPLACE
        } else {
            rustix::fs::RenameFlags::empty()
        };
        if let Err(error) = rustix::fs::renameat_with(
            &parent.directory,
            &temporary.name,
            &parent.directory,
            &parent.name,
            flags,
        ) {
            return Err(if error == rustix::io::Errno::EXIST {
                Known(conflict())
            } else {
                Unknown(ioError(error))
            });
        }
        temporary.renamed = true;
        afterRename().map_err(Unknown)?;
        parent
            .directory
            .sync_all()
            .map_err(|error| Unknown(ioError(error)))?;
        let after = parent.snapshot(false).map_err(Unknown)?;
        if after.sha256 != preview.FileChangeDetails().expect("File preview").afterSha256 {
            return Err(Unknown(conflict()));
        }
        Ok(FileChangeReceipt {
            preview: preview.clone(),
            afterVersion: after.version,
            outcome: "applied".into(),
        })
    }
}

#[derive(Debug)]
pub(crate) enum MutationError {
    Known(Fault),
    Unknown(Fault),
}
impl Parent {
    fn snapshot(&self, writing: bool) -> Result<Snapshot> {
        let descriptor = match rustix::fs::openat2(
            &self.directory,
            &self.name,
            (if writing {
                OFlags::RDWR
            } else {
                OFlags::RDONLY
            }) | OFlags::CLOEXEC
                | OFlags::NONBLOCK,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS,
        ) {
            Ok(descriptor) => descriptor,
            Err(rustix::io::Errno::NOENT) => return Ok(Snapshot::missing()),
            Err(_) => {
                return Err(Fault::new(
                    "workspace.pathDenied",
                    "Target cannot be opened as an authorized ordinary file",
                ));
            }
        };
        let mut file = File::from(descriptor);
        let before = file.metadata().map_err(ioError)?;
        if !before.is_file() || before.nlink() != 1 {
            return Err(Fault::new(
                "file.unsupported",
                "File tools require a regular file with one link",
            ));
        }
        if before.len() > MAX_FILE_BYTES as u64 {
            return Err(Fault::new(
                "file.limit",
                format!(
                    "File content exceeds {}",
                    ArmillaryCore::Limits::byteSize(MAX_FILE_BYTES)
                ),
            ));
        }
        if writing
            && (before.uid() != rustix::process::geteuid().as_raw()
                || before.mode() & 0o7000 != 0
                || before.mode() & 0o222 == 0)
        {
            return Err(Fault::new(
                "file.metadataUnsupported",
                "Mutation requires an owned writable file without special permission bits",
            ));
        }
        let acl = if writing { accessAcl(&file)? } else { None };
        let mut bytes = Vec::new();
        (&mut file)
            .take(MAX_FILE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(ioError)?;
        let after = file.metadata().map_err(ioError)?;
        if metadataKey(&before) != metadataKey(&after) {
            return Err(conflict());
        }
        let text = String::from_utf8(bytes)
            .map_err(|_| Fault::new("file.notText", "File is not UTF-8 text"))?;
        checkText(&text)?;
        let sha256 = digest(text.as_bytes());
        let version = digest(
            &ArmillaryCore::StableJson::toVec(
                &json!({"metadata":metadataKey(&after),"sha256":sha256}),
            )
            .expect("JSON"),
        );
        Ok(Snapshot {
            text,
            version,
            sha256,
            metadata: Some(after),
            acl,
        })
    }
    fn plan(&self, mutation: &Mutation) -> Result<Plan> {
        let before = self.snapshot(true)?;
        if mutation.expectedVersion() != before.version {
            return Err(conflict());
        }
        let after = match mutation {
            Mutation::Write(write) => write.content.clone(),
            Mutation::Edit(edit) => {
                if before.metadata.is_none() {
                    return Err(conflict());
                }
                let (old, new) = (edit.oldText.as_str(), edit.newText.as_str());
                if old.is_empty() {
                    return Err(Fault::new("file.match", "Edit requires nonempty oldText"));
                }
                let count = before.text.matches(old).count();
                if count == 0 || (count != 1 && !edit.replaceAll) {
                    return Err(Fault::new(
                        "file.match",
                        "Edit requires exactly one match unless replaceAll is true",
                    )
                    .param("matches", count as u64));
                }
                let length = before.text.len() - count * old.len();
                if count
                    .checked_mul(new.len())
                    .and_then(|total| total.checked_add(length))
                    .is_none_or(|total| total > MAX_FILE_BYTES)
                {
                    return Err(Fault::new(
                        "file.limit",
                        format!(
                            "Replacement would exceed {}",
                            ArmillaryCore::Limits::byteSize(MAX_FILE_BYTES)
                        ),
                    ));
                }
                before.text.replace(old, new)
            }
        };
        checkText(&after)?;
        let path = mutation.path();
        let change = FileChangePreview {
            path: path.into(),
            operation: if before.metadata.is_none() {
                "create"
            } else if matches!(mutation, Mutation::Edit(_)) {
                "edit"
            } else {
                "replace"
            }
            .into(),
            beforeVersion: before.version.clone(),
            beforeSha256: before.sha256.clone(),
            afterSha256: digest(after.as_bytes()),
            beforeSize: before.text.len().to_string(),
            afterSize: after.len().to_string(),
            diff: unifiedDiff(path, &before.text, &after, before.metadata.is_some()),
        };
        let preview = filePreview(change);
        validatePreview(&preview)?;
        Ok(Plan {
            before,
            after,
            preview,
        })
    }
}

/// Arguments of Write as its input schema declares them.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WriteArguments {
    path: String,
    expectedVersion: String,
    content: String,
}
/// Arguments of Edit as its input schema declares them; an edit that does not
/// ask for `replaceAll` replaces exactly one match.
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
/// A file mutation decoded once from the arguments of its tool call.
enum Mutation {
    Write(WriteArguments),
    Edit(EditArguments),
}
impl Mutation {
    fn decode(call: &ToolCall) -> Result<Self> {
        let invalid =
            |error: serde_json::Error| Fault::new("tool.invalidArguments", error.to_string());
        match call.name.as_str() {
            "Write" => serde_json::from_value(call.arguments.clone())
                .map(Self::Write)
                .map_err(invalid),
            "Edit" => serde_json::from_value(call.arguments.clone())
                .map(Self::Edit)
                .map_err(invalid),
            _ => Err(Fault::new("tool.unknown", "Unknown file mutation")),
        }
    }
    fn path(&self) -> &str {
        match self {
            Self::Write(write) => &write.path,
            Self::Edit(edit) => &edit.path,
        }
    }
    fn expectedVersion(&self) -> &str {
        match self {
            Self::Write(write) => &write.expectedVersion,
            Self::Edit(edit) => &edit.expectedVersion,
        }
    }
}

struct Temporary<'a> {
    parent: &'a File,
    name: String,
    file: File,
    renamed: bool,
}
impl<'a> Temporary<'a> {
    fn new(parent: &'a File) -> Result<Self> {
        let name = format!(".armillary-{}.tmp", ArmillaryCore::id());
        let file = rustix::fs::openat(
            parent,
            &name,
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )
        .map(File::from)
        .map_err(ioError)?;
        Ok(Self {
            parent,
            name,
            file,
            renamed: false,
        })
    }
}
impl Drop for Temporary<'_> {
    fn drop(&mut self) {
        if !self.renamed {
            // Drop path: no caller is left to hear that the temporary file could not be removed.
            let _ = rustix::fs::unlinkat(self.parent, &self.name, rustix::fs::AtFlags::empty());
        }
    }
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

#[cfg(test)]
mod Tests;
