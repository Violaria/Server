//! Versioned text files. Directory locks coordinate Armillary Hosts; ordinary
//! editors do not participate. POSIX rename is atomic replacement, not content CAS.
use super::Workspace;
use ArmillaryProtocol::{FileChangePreview, FileChangeReceipt, SideEffect, ToolCall, ToolPreview};
use ArmillaryServerPorts::{
    Control, Digest, Fault, FilePreview, Result, Schemas::SchemaCache, ToolSpec, ValidatePreview,
};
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

pub const MaxFileBytes: usize = 131_072;
const MaxArgumentBytes: usize = 655_360;
/// The longest patch ApplyPatch takes.
const MaxPatchBytes: usize = 600_000;

#[derive(Default)]
pub(crate) struct FileTools {
    Entries: BTreeMap<String, (ToolSpec, Arc<jsonschema::Validator>)>,
}
impl FileTools {
    pub fn New(Descriptions: BTreeMap<String, String>, Schemas: &SchemaCache) -> Result<Self> {
        let mut Entries = BTreeMap::new();
        for (Name, Description) in Descriptions {
            if !["InspectFile", "Write", "Edit", "ApplyPatch"].contains(&Name.as_str())
                || Description.trim().is_empty()
            {
                return Err(Fault::New(
                    "Tool.Config",
                    "File tools require a known name and an explicit description",
                ));
            }
            let mut Properties = json!({"Path":{"type":"string","minLength":1,"maxLength":4096}});
            let mut Required = vec!["Path"];
            if Name == "ApplyPatch" {
                Properties["Input"] =
                    json!({"type":"string","minLength":1,"maxLength":MaxPatchBytes});
                Required.push("Input");
                Required.retain(|Field| *Field != "Path");
                Properties = json!({"Input":Properties["Input"].clone()});
            } else if Name != "InspectFile" {
                Properties["ExpectedVersion"] = json!({"type":"string","pattern":if Name=="Write" {"^(Missing|[0-9a-f]{64})$"} else {"^[0-9a-f]{64}$"}});
            }
            if Name == "Write" {
                Properties["Content"] = json!({"type":"string","maxLength":MaxFileBytes});
                Required.push("Content");
            } else if Name == "Edit" {
                Properties["OldText"] =
                    json!({"type":"string","minLength":1,"maxLength":MaxFileBytes});
                Properties["NewText"] = json!({"type":"string","maxLength":MaxFileBytes});
                Properties["ReplaceAll"] = json!({"type":"boolean"});
                Required.extend(["OldText", "NewText"]);
            }
            let Schema = json!({"type":"object","properties":Properties,"required":Required,"additionalProperties":false});
            let Validator = Schemas
                .Compiled(&Schema)
                .map_err(|Error| Fault::New("Tool.Schema", Error))?;
            let Spec = ToolSpec {
                Freeform: (Name == "ApplyPatch").then(|| ArmillaryProtocol::FreeformFormat {
                    Syntax: "Lark".into(),
                    Definition: ArmillaryServerPorts::Patch::Grammar.into(),
                }),
                Name: Name.clone(),
                Description,
                InputSchema: Schema,
                OutputSchema: json!({"type":"object"}),
                SideEffect: if Name == "InspectFile" {
                    SideEffect::None
                } else {
                    SideEffect::Reconcile
                },
                ImplementationDigest: "armillaryFiles".into(),
                Attributes: match Name.as_str() {
                    "Write" => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                        "File.Write",
                        ArmillaryProtocol::ToolApprovalKind::Effect,
                        ArmillaryProtocol::ToolScope::Both,
                    ),
                    "Edit" | "ApplyPatch" => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                        "File.Edit",
                        ArmillaryProtocol::ToolApprovalKind::Effect,
                        ArmillaryProtocol::ToolScope::Both,
                    ),
                    _ => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                        "File.Inspect",
                        ArmillaryProtocol::ToolApprovalKind::Never,
                        ArmillaryProtocol::ToolScope::Both,
                    ),
                },
            };
            Entries.insert(Name, (Spec, Validator));
        }
        Ok(Self { Entries })
    }
    pub fn Contains(&self, Name: &str) -> bool {
        self.Entries.contains_key(Name)
    }
    pub fn Describe(&self) -> Vec<ToolSpec> {
        self.Entries
            .values()
            .map(|(Spec, _)| Spec.clone())
            .collect()
    }
    pub fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        let (Spec, Validator) = self
            .Entries
            .get(&Call.Name)
            .ok_or_else(|| Fault::New("Tool.Unknown", "File tool is not configured"))?;
        Validator
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        if ArmillaryServerPorts::StableJson::ToVec(&Call.Arguments)
            .expect("JSON")
            .len()
            > MaxArgumentBytes
        {
            return Err(Fault::New(
                "File.Limit",
                format!(
                    "Encoded file arguments exceed {}",
                    ArmillaryServerPorts::Limits::ByteSize(MaxArgumentBytes)
                ),
            ));
        }
        Ok(Spec.clone())
    }
}

// POSIX ACL is the sole supported extended attribute. Linux bounds the entire
// xattr list and each value to 64 KiB; keep allocation bounded under races.
fn AccessAcl(File: &File) -> Result<Option<Vec<u8>>> {
    let mut Names = vec![0; 65_536];
    let Length = rustix::fs::flistxattr(File, Names.as_mut_slice()).map_err(IoError)?;
    let mut Acl = None;
    for Name in Names[..Length]
        .split(|Byte| *Byte == 0)
        .filter(|Segment| !Segment.is_empty())
    {
        if Name != b"system.posix_acl_access" {
            return Err(Fault::New(
                "File.MetadataUnsupported",
                "Only POSIX access ACL metadata is supported for mutation",
            ));
        }
        let mut Value = vec![0; 65_536];
        let Length = rustix::fs::fgetxattr(File, "system.posix_acl_access", Value.as_mut_slice())
            .map_err(IoError)?;
        Value.truncate(Length);
        Acl = Some(Value);
    }
    Ok(Acl)
}

struct Snapshot {
    Text: String,
    Version: String,
    Sha256: String,
    Metadata: Option<Metadata>,
    Acl: Option<Vec<u8>>,
}
impl Snapshot {
    fn Missing() -> Self {
        Self {
            Text: String::new(),
            Version: "Missing".into(),
            Sha256: String::new(),
            Metadata: None,
            Acl: None,
        }
    }
    fn Value(&self, Path: &str) -> Value {
        json!({"Path":Path,"Exists":self.Metadata.is_some(),"Text":self.Text,"Version":self.Version,"Sha256":self.Sha256,"Size":self.Text.len().to_string()})
    }
}
struct Parent {
    Directory: File,
    Name: String,
}
struct Plan {
    Before: Snapshot,
    After: String,
    Preview: ToolPreview,
}

fn IoError(Error: impl std::fmt::Display) -> Fault {
    Fault::New("File.Io", Error.to_string())
}
fn Conflict() -> Fault {
    Fault::New(
        "File.Conflict",
        "File version changed; inspect it again before proposing a new change",
    )
}
fn CheckText(Text: &str) -> Result<()> {
    if Text.len() > MaxFileBytes {
        return Err(Fault::New(
            "File.Limit",
            format!(
                "File content exceeds {}",
                ArmillaryServerPorts::Limits::ByteSize(MaxFileBytes)
            ),
        ));
    }
    if Text
        .chars()
        .any(|Character| Character.is_control() && !['\n', '\r', '\t'].contains(&Character))
    {
        return Err(Fault::New(
            "File.NotText",
            "File tools accept UTF-8 text without binary control characters",
        ));
    }
    Ok(())
}
fn MetadataKey(Metadata: &Metadata) -> Value {
    json!([
        Metadata.dev().to_string(),
        Metadata.ino().to_string(),
        Metadata.len().to_string(),
        Metadata.mtime().to_string(),
        Metadata.mtime_nsec().to_string(),
        Metadata.ctime().to_string(),
        Metadata.ctime_nsec().to_string(),
        Metadata.mode(),
        Metadata.uid(),
        Metadata.gid(),
        Metadata.nlink().to_string()
    ])
}

impl Workspace {
    fn FileParent(&self, Relative: &str) -> Result<Parent> {
        let Path = Path::new(Relative);
        if Relative.is_empty()
            || Relative
                .split('/')
                .any(|Part| Part.is_empty() || Part == "." || Part == "..")
            || Relative.chars().any(char::is_control)
            || Path
                .components()
                .any(|Components| !matches!(Components, Component::Normal(_)))
        {
            return Err(Fault::New(
                "Workspace.PathDenied",
                "File path must be a clean relative path",
            ));
        }
        let Name = Path
            .file_name()
            .and_then(|Name| Name.to_str())
            .ok_or_else(|| Fault::New("Workspace.PathDenied", "File name is invalid"))?
            .to_owned();
        let Parent = Path
            .parent()
            .filter(|Parent| !Parent.as_os_str().is_empty())
            // A bare file name lives in the workspace directory itself.
            .unwrap_or(Path::new("."));
        let Directory = rustix::fs::openat2(
            self.Directory.as_ref(),
            Parent,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS,
        )
        .map(File::from)
        .map_err(|_| {
            Fault::New(
                "Workspace.PathDenied",
                "Parent directory is missing or is not an authorized ordinary directory",
            )
        })?;
        Ok(Parent { Directory, Name })
    }
    /// The text of a file a patch reads, or nothing when the file or its
    /// directory does not exist yet.
    fn PatchText(&self, Relative: &str) -> Result<Option<String>> {
        let Parent = match self.FileParent(Relative) {
            Ok(Parent) => Parent,
            Err(Error)
                if Relative
                    .split('/')
                    .all(|Part| !Part.is_empty() && Part != "." && Part != "..") =>
            {
                return if self
                    .Path
                    .join(Relative)
                    .parent()
                    .is_some_and(|Directory| !Directory.exists())
                {
                    Ok(None)
                } else {
                    Err(Error)
                };
            }
            Err(Error) => return Err(Error),
        };
        let Snapshot = Parent.Snapshot(false)?;
        Ok(Snapshot.Metadata.is_some().then_some(Snapshot.Text))
    }
    fn PatchPlan(
        &self,
        Call: &ToolCall,
    ) -> Result<(Vec<ArmillaryServerPorts::Patch::PlannedFile>, ToolPreview)> {
        let Input = Call.Arguments["Input"]
            .as_str()
            .ok_or_else(|| Fault::New("Tool.InvalidArguments", "ApplyPatch requires Input"))?;
        let Planned = ArmillaryServerPorts::Patch::Plan(Input, |Path| self.PatchText(Path))?;
        for File in &Planned.0 {
            if let Some(After) = &File.After {
                if After.len() > MaxFileBytes {
                    return Err(Fault::New(
                        "File.Limit",
                        format!(
                            "{} would exceed {}",
                            File.Path,
                            ArmillaryServerPorts::Limits::ByteSize(MaxFileBytes)
                        ),
                    ));
                }
                CheckText(After)?;
            }
        }
        ValidatePreview(&Planned.1)?;
        Ok(Planned)
    }
    pub(crate) fn PreparePatch(&self, Call: &ToolCall) -> Result<ToolPreview> {
        self.PatchPlan(Call).map(|(_, Preview)| Preview)
    }
    /// Applies an approved patch: every file, or none when one fails and the
    /// ones written can be taken back.
    pub(crate) fn ApplyPatch(
        &self,
        Call: &ToolCall,
        Preview: &ToolPreview,
        Control: &Control,
    ) -> std::result::Result<(Value, ArmillaryProtocol::EffectReceipt), MutationError> {
        use MutationError::Known;
        let (Files, Planned) = self.PatchPlan(Call).map_err(Known)?;
        if &Planned != Preview {
            return Err(Known(Conflict()));
        }
        let mut Done: Vec<&ArmillaryServerPorts::Patch::PlannedFile> = Vec::new();
        for File in &Files {
            if let Err(Error) = self.PatchFile(Call, &File.Path, File.After.as_deref(), Control) {
                for Written in Done.into_iter().rev() {
                    if self
                        .PatchFile(Call, &Written.Path, Written.Before.as_deref(), Control)
                        .is_err()
                    {
                        // A file that cannot be taken back leaves the outcome open.
                        return Err(MutationError::Unknown(Error.Into()));
                    }
                }
                return Err(Error);
            }
            Done.push(File);
        }
        let Outcomes: Vec<ArmillaryProtocol::PatchFileOutcome> = Files
            .iter()
            .map(|File| ArmillaryProtocol::PatchFileOutcome {
                Path: File.Path.clone(),
                Outcome: match (&File.Before, &File.After) {
                    (None, _) => "Created",
                    (_, None) => "Deleted",
                    _ => "Edited",
                }
                .into(),
                AfterVersion: File
                    .After
                    .as_ref()
                    .map(|Text| ArmillaryServerPorts::Digest(Text.as_bytes())),
            })
            .collect();
        let Content = json!({ "Files": Outcomes });
        Ok((
            Content,
            ArmillaryProtocol::EffectReceipt::Patch(ArmillaryProtocol::PatchEffectReceipt {
                Kind: "Patch".into(),
                Patch: ArmillaryProtocol::PatchReceipt {
                    Preview: Preview.clone(),
                    Files: Outcomes,
                },
            }),
        ))
    }
    /// Writes one file of a patch whole, or removes it.
    fn PatchFile(
        &self,
        Call: &ToolCall,
        Relative: &str,
        Text: Option<&str>,
        Control: &Control,
    ) -> std::result::Result<(), MutationError> {
        use MutationError::{Known, Unknown};
        let Some(Text) = Text else {
            let Parent = self.FileParent(Relative).map_err(Known)?;
            return rustix::fs::unlinkat(
                &Parent.Directory,
                &Parent.Name,
                rustix::fs::AtFlags::empty(),
            )
            .map_err(|Error| Unknown(IoError(Error)));
        };
        self.Directories(Relative).map_err(Known)?;
        let Write = ToolCall {
            Id: Call.Id.clone(),
            Name: "Write".into(),
            Arguments: json!({"Path":Relative,"Content":Text}),
        };
        let Preview = self.PrepareFile(&Write).map_err(Known)?;
        self.ApplyFile(&Write, &Preview, Control).map(|_| ())
    }
    /// Creates the missing directories above a file, refusing any link on the way.
    fn Directories(&self, Relative: &str) -> Result<()> {
        let mut Directory = self.Path.clone();
        let Parts: Vec<&str> = Relative.split('/').collect();
        for Part in &Parts[..Parts.len().saturating_sub(1)] {
            Directory.push(Part);
            match std::fs::symlink_metadata(&Directory) {
                Ok(Metadata) if Metadata.is_dir() => {}
                Ok(_) => {
                    return Err(Fault::New(
                        "Workspace.PathDenied",
                        "A parent of the file is not an ordinary directory",
                    ));
                }
                Err(_) => std::fs::create_dir(&Directory).map_err(IoError)?,
            }
        }
        Ok(())
    }
    pub(crate) fn InspectFile(&self, Relative: &str) -> Result<Value> {
        let Parent = self.FileParent(Relative)?;
        Ok(Parent.Snapshot(false)?.Value(Relative))
    }
    pub(crate) fn PrepareFile(&self, Call: &ToolCall) -> Result<ToolPreview> {
        let Mutation = Mutation::Decode(Call)?;
        self.FileParent(Mutation.Path())?
            .Plan(&Mutation)
            .map(|Plan| Plan.Preview)
    }
    pub(crate) fn ApplyFile(
        &self,
        Call: &ToolCall,
        Preview: &ToolPreview,
        Control: &Control,
    ) -> std::result::Result<FileChangeReceipt, MutationError> {
        self.ApplyFileInner(Call, Preview, Control, || Ok(()))
    }
    fn ApplyFileInner(
        &self,
        Call: &ToolCall,
        Preview: &ToolPreview,
        Control: &Control,
        AfterRename: impl FnOnce() -> Result<()>,
    ) -> std::result::Result<FileChangeReceipt, MutationError> {
        use MutationError::{Known, Unknown};
        ValidatePreview(Preview).map_err(Known)?;
        let Mutation = Mutation::Decode(Call).map_err(Known)?;
        let Path = Mutation.Path();
        let Parent = self.FileParent(Path).map_err(Known)?;
        let _Lease = self.MutationLease().map_err(Known)?;
        if Control.Cancel.is_cancelled() {
            return Err(Known(Fault::Cancelled()));
        }
        let Plan = Parent.Plan(&Mutation).map_err(Known)?;
        if &Plan.Preview != Preview {
            return Err(Known(Conflict()));
        }
        if Plan.Before.Metadata.is_some() && Plan.Before.Text == Plan.After {
            return Ok(FileChangeReceipt {
                Preview: Preview.clone(),
                AfterVersion: Plan.Before.Version,
                Outcome: "Unchanged".into(),
            });
        }
        let mut Temporary = Temporary::New(&Parent.Directory).map_err(Known)?;
        Temporary
            .File
            .write_all(Plan.After.as_bytes())
            .map_err(|Error| Known(IoError(Error)))?;
        if let Some(Metadata) = &Plan.Before.Metadata {
            rustix::fs::fchown(
                &Temporary.File,
                None,
                Some(rustix::process::Gid::from_raw(Metadata.gid())),
            )
            .map_err(|Error| Known(IoError(Error)))?;
            rustix::fs::fchmod(
                &Temporary.File,
                Mode::from_bits_truncate(Metadata.mode() & 0o777),
            )
            .map_err(|Error| Known(IoError(Error)))?;
        }
        if Plan.Before.Metadata.is_some() {
            // Replace inherited directory ACL with the exact existing access ACL.
            // Never silently add grants from the parent or drop existing grants.
            if let Some(Acl) = &Plan.Before.Acl {
                rustix::fs::fsetxattr(
                    &Temporary.File,
                    "system.posix_acl_access",
                    Acl,
                    rustix::fs::XattrFlags::empty(),
                )
                .map_err(|Error| Known(IoError(Error)))?;
            } else {
                match rustix::fs::fremovexattr(&Temporary.File, "system.posix_acl_access") {
                    Ok(()) | Err(rustix::io::Errno::NODATA) | Err(rustix::io::Errno::NOTSUP) => {}
                    Err(Error) => return Err(Known(IoError(Error))),
                }
            }
        }
        Temporary
            .File
            .sync_all()
            .map_err(|Error| Known(IoError(Error)))?;
        // This check catches changes during staging. External writers that do not
        // participate in flock still have a check/rename race; see the contract.
        if Parent.Snapshot(true).map_err(Known)?.Version != Plan.Before.Version {
            return Err(Known(Conflict()));
        }
        let CurrentParent = self.FileParent(Path).map_err(Known)?;
        let OriginalMeta = Parent
            .Directory
            .metadata()
            .map_err(|Error| Known(IoError(Error)))?;
        let CurrentMeta = CurrentParent
            .Directory
            .metadata()
            .map_err(|Error| Known(IoError(Error)))?;
        if (OriginalMeta.dev(), OriginalMeta.ino()) != (CurrentMeta.dev(), CurrentMeta.ino()) {
            return Err(Known(Conflict()));
        }
        if Control.Cancel.is_cancelled() {
            return Err(Known(Fault::Cancelled()));
        }
        let Flags = if Plan.Before.Metadata.is_none() {
            rustix::fs::RenameFlags::NOREPLACE
        } else {
            rustix::fs::RenameFlags::empty()
        };
        if let Err(Error) = rustix::fs::renameat_with(
            &Parent.Directory,
            &Temporary.Name,
            &Parent.Directory,
            &Parent.Name,
            Flags,
        ) {
            return Err(if Error == rustix::io::Errno::EXIST {
                Known(Conflict())
            } else {
                Unknown(IoError(Error))
            });
        }
        Temporary.Renamed = true;
        AfterRename().map_err(Unknown)?;
        Parent
            .Directory
            .sync_all()
            .map_err(|Error| Unknown(IoError(Error)))?;
        let After = Parent.Snapshot(false).map_err(Unknown)?;
        if After.Sha256
            != Preview
                .FileChangeDetails()
                .expect("File preview")
                .AfterSha256
        {
            return Err(Unknown(Conflict()));
        }
        Ok(FileChangeReceipt {
            Preview: Preview.clone(),
            AfterVersion: After.Version,
            Outcome: "Applied".into(),
        })
    }
}

#[derive(Debug)]
pub(crate) enum MutationError {
    Known(Fault),
    Unknown(Fault),
}
impl MutationError {
    fn Into(self) -> Fault {
        match self {
            Self::Known(Fault) | Self::Unknown(Fault) => Fault,
        }
    }
}
impl Parent {
    fn Snapshot(&self, Writing: bool) -> Result<Snapshot> {
        let Descriptor = match rustix::fs::openat2(
            &self.Directory,
            &self.Name,
            (if Writing {
                OFlags::RDWR
            } else {
                OFlags::RDONLY
            }) | OFlags::CLOEXEC
                | OFlags::NONBLOCK,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS,
        ) {
            Ok(Descriptor) => Descriptor,
            Err(rustix::io::Errno::NOENT) => return Ok(Snapshot::Missing()),
            Err(_) => {
                return Err(Fault::New(
                    "Workspace.PathDenied",
                    "Target cannot be opened as an authorized ordinary file",
                ));
            }
        };
        let mut File = File::from(Descriptor);
        let Before = File.metadata().map_err(IoError)?;
        if !Before.is_file() || Before.nlink() != 1 {
            return Err(Fault::New(
                "File.Unsupported",
                "File tools require a regular file with one link",
            ));
        }
        if Before.len() > MaxFileBytes as u64 {
            return Err(Fault::New(
                "File.Limit",
                format!(
                    "File content exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(MaxFileBytes)
                ),
            ));
        }
        if Writing
            && (Before.uid() != rustix::process::geteuid().as_raw()
                || Before.mode() & 0o7000 != 0
                || Before.mode() & 0o222 == 0)
        {
            return Err(Fault::New(
                "File.MetadataUnsupported",
                "Mutation requires an owned writable file without special permission bits",
            ));
        }
        let Acl = if Writing { AccessAcl(&File)? } else { None };
        let mut Bytes = Vec::new();
        (&mut File)
            .take(MaxFileBytes as u64 + 1)
            .read_to_end(&mut Bytes)
            .map_err(IoError)?;
        let After = File.metadata().map_err(IoError)?;
        if MetadataKey(&Before) != MetadataKey(&After) {
            return Err(Conflict());
        }
        let Text = String::from_utf8(Bytes)
            .map_err(|_| Fault::New("File.NotText", "File is not UTF-8 text"))?;
        CheckText(&Text)?;
        let Sha256 = Digest(Text.as_bytes());
        let Version = Digest(
            &ArmillaryServerPorts::StableJson::ToVec(
                &json!({"Metadata":MetadataKey(&After),"Sha256":Sha256}),
            )
            .expect("JSON"),
        );
        Ok(Snapshot {
            Text,
            Version,
            Sha256,
            Metadata: Some(After),
            Acl,
        })
    }
    fn Plan(&self, Mutation: &Mutation) -> Result<Plan> {
        let Before = self.Snapshot(true)?;
        // Without an expected version the approved preview pins the file.
        if Mutation
            .ExpectedVersion()
            .is_some_and(|Expected| Expected != Before.Version)
        {
            return Err(Conflict());
        }
        let After = match Mutation {
            Mutation::Write(Write) => Write.Content.clone(),
            Mutation::Edit(Edit) => {
                if Before.Metadata.is_none() {
                    return Err(Conflict());
                }
                let (Old, New) = (Edit.OldText.as_str(), Edit.NewText.as_str());
                if Old.is_empty() {
                    return Err(Fault::New("File.Match", "Edit requires nonempty OldText"));
                }
                let Count = Before.Text.matches(Old).count();
                if Count == 0 || (Count != 1 && !Edit.ReplaceAll) {
                    return Err(Fault::New(
                        "File.Match",
                        "Edit requires exactly one match unless ReplaceAll is true",
                    )
                    .Param("Matches", Count as u64));
                }
                let Length = Before.Text.len() - Count * Old.len();
                if Count
                    .checked_mul(New.len())
                    .and_then(|Total| Total.checked_add(Length))
                    .is_none_or(|Total| Total > MaxFileBytes)
                {
                    return Err(Fault::New(
                        "File.Limit",
                        format!(
                            "Replacement would exceed {}",
                            ArmillaryServerPorts::Limits::ByteSize(MaxFileBytes)
                        ),
                    ));
                }
                Before.Text.replace(Old, New)
            }
        };
        CheckText(&After)?;
        let Path = Mutation.Path();
        let Change = FileChangePreview {
            Path: Path.into(),
            Operation: if Before.Metadata.is_none() {
                "Create"
            } else if matches!(Mutation, Mutation::Edit(_)) {
                "Edit"
            } else {
                "Replace"
            }
            .into(),
            BeforeVersion: Before.Version.clone(),
            BeforeSha256: Before.Sha256.clone(),
            AfterSha256: Digest(After.as_bytes()),
            BeforeSize: Before.Text.len().to_string(),
            AfterSize: After.len().to_string(),
            Diff: UnifiedDiff(Path, &Before.Text, &After, Before.Metadata.is_some()),
        };
        let Preview = FilePreview(Change);
        ValidatePreview(&Preview)?;
        Ok(Plan {
            Before,
            After,
            Preview,
        })
    }
}

/// Arguments of Write as its input schema declares them.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteArguments {
    Path: String,
    ExpectedVersion: Option<String>,
    Content: String,
}
/// Arguments of Edit as its input schema declares them; an edit that does not
/// ask for `replaceAll` replaces exactly one match.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EditArguments {
    Path: String,
    ExpectedVersion: Option<String>,
    OldText: String,
    NewText: String,
    #[serde(default)]
    ReplaceAll: bool,
}
/// A file mutation decoded once from the arguments of its tool call.
enum Mutation {
    Write(WriteArguments),
    Edit(EditArguments),
}
impl Mutation {
    fn Decode(Call: &ToolCall) -> Result<Self> {
        let Invalid =
            |Error: serde_json::Error| Fault::New("Tool.InvalidArguments", Error.to_string());
        match Call.Name.as_str() {
            "Write" => serde_json::from_value(Call.Arguments.clone())
                .map(Self::Write)
                .map_err(Invalid),
            "Edit" => serde_json::from_value(Call.Arguments.clone())
                .map(Self::Edit)
                .map_err(Invalid),
            _ => Err(Fault::New("Tool.Unknown", "Unknown file mutation")),
        }
    }
    fn Path(&self) -> &str {
        match self {
            Self::Write(Write) => &Write.Path,
            Self::Edit(Edit) => &Edit.Path,
        }
    }
    fn ExpectedVersion(&self) -> Option<&str> {
        match self {
            Self::Write(Write) => Write.ExpectedVersion.as_deref(),
            Self::Edit(Edit) => Edit.ExpectedVersion.as_deref(),
        }
    }
}

struct Temporary<'a> {
    Parent: &'a File,
    Name: String,
    File: File,
    Renamed: bool,
}
impl<'a> Temporary<'a> {
    fn New(Parent: &'a File) -> Result<Self> {
        let Name = format!(".armillary-{}.tmp", ArmillaryServerPorts::Id());
        let File = rustix::fs::openat(
            Parent,
            &Name,
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )
        .map(File::from)
        .map_err(IoError)?;
        Ok(Self {
            Parent,
            Name,
            File,
            Renamed: false,
        })
    }
}
impl Drop for Temporary<'_> {
    fn drop(&mut self) {
        if !self.Renamed {
            // Drop path: no caller is left to hear that the temporary file could not be removed.
            if rustix::fs::unlinkat(self.Parent, &self.Name, rustix::fs::AtFlags::empty()).is_err()
            {
                eprintln!("Temporary workspace file removal failed");
            }
        }
    }
}

fn UnifiedDiff(Path: &str, Before: &str, After: &str, Existed: bool) -> String {
    if Existed && Before == After {
        return String::new();
    }
    let Old: Vec<_> = Before.split_inclusive('\n').collect();
    let New: Vec<_> = After.split_inclusive('\n').collect();
    let Prefix = Old
        .iter()
        .zip(&New)
        .take_while(|(OldLine, NewLine)| OldLine == NewLine)
        .count();
    let Suffix = Old[Prefix..]
        .iter()
        .rev()
        .zip(New[Prefix..].iter().rev())
        .take_while(|(OldLine, NewLine)| OldLine == NewLine)
        .count();
    let Start = Prefix.saturating_sub(3);
    let OldEnd = (Old.len() - Suffix + 3).min(Old.len());
    let NewEnd = (New.len() - Suffix + 3).min(New.len());
    let OldCount = OldEnd - Start;
    let NewCount = NewEnd - Start;
    let mut Out = format!(
        "--- {}\n+++ b/{Path}\n@@ -{},{} +{},{} @@\n",
        if Existed {
            format!("a/{Path}")
        } else {
            "/dev/null".into()
        },
        if OldCount == 0 { Start } else { Start + 1 },
        OldCount,
        if NewCount == 0 { Start } else { Start + 1 },
        NewCount
    );
    let mut Line = |Prefix: char, Text: &str| {
        Out.push(Prefix);
        Out.push_str(Text);
        if !Text.ends_with('\n') {
            Out.push_str("\n\\ No newline at end of file\n");
        }
    };
    for Text in &Old[Start..Prefix] {
        Line(' ', Text);
    }
    for Text in &Old[Prefix..Old.len() - Suffix] {
        Line('-', Text);
    }
    for Text in &New[Prefix..New.len() - Suffix] {
        Line('+', Text);
    }
    for Text in &Old[Old.len() - Suffix..OldEnd] {
        Line(' ', Text);
    }
    Out
}

#[cfg(test)]
mod Tests;
