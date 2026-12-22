//! Project content is read relative to the pinned directory. No path follows symlinks.
use super::*;
use ArmillaryProtocol::{ProjectFileRequest, SettingsFile, SkillDefinition};
use ArmillaryServerPorts::{
    Digest,
    Layers::{Instruction, Project},
    SkillFiles::FrontMatter,
};
const FileBytes: usize = 65536;
const SkillCount: usize = 32;
const Directory: &str = ".armillary/skills";

fn Skill(Text: &str) -> Option<SkillDefinition> {
    let (Fields, Content) = FrontMatter(Text);
    let Field = |Key: &str| Fields.get(Key)?.first().cloned();
    let Id = Field("name")?;
    if !Id.starts_with(|C: char| C.is_ascii_alphabetic())
        || !Id
            .bytes()
            .all(|B| B.is_ascii_alphanumeric() || matches!(B, b'-' | b'_'))
    {
        return None;
    }
    let Arguments: Vec<_> = Fields
        .get("arguments")
        .into_iter()
        .flatten()
        .flat_map(|Line| Line.split([',', ' ']))
        .filter(|Name| !Name.is_empty())
        .map(str::to_owned)
        .collect();
    let Skill = SkillDefinition {
        Id,
        Revision: 1,
        Description: Field("description")?,
        Content: Content.into(),
        ArgumentNames: (!Arguments.is_empty()).then_some(Arguments),
        ArgumentHint: Field("argument-hint"),
        DisableModelInvocation: Some(false),
        UserInvocable: Some(true),
        EmptyArgumentsContent: None,
    };
    ArmillaryProtocol::ValidateDocument("SkillDefinition", &json!(Skill)).ok()?;
    ArmillaryServerPorts::Skills::ValidateDefinition(&Skill).ok()?;
    Some(Skill)
}

fn Report(Path: &str, Error: &str) -> SettingsFile {
    SettingsFile {
        Path: Path.into(),
        Sha256: None,
        Error: Some(Error.into()),
        Skill: None,
    }
}

/// An instruction file in an ancestor folder, not followed through a link.
fn AncestorFile(Path: &std::path::Path) -> Option<std::io::Result<std::fs::File>> {
    match std::fs::symlink_metadata(Path) {
        Err(Error) if Error.kind() == std::io::ErrorKind::NotFound => None,
        Ok(Meta) if Meta.is_file() => Some(std::fs::File::open(Path)),
        Ok(_) => Some(Err(std::io::Error::other("not a file"))),
        Err(Error) => Some(Err(Error)),
    }
}

impl Workspace {
    fn ProjectFile(&self, Project: &mut Project, Path: &str, IsSkill: bool) {
        let File = match self.OpenIfPresent(Path) {
            Ok(None) => return,
            Ok(Some(File)) if File.metadata().is_ok_and(|Meta| Meta.is_file()) => File,
            _ => {
                Project.Files.push(Report(Path, "Unavailable"));
                return;
            }
        };
        Self::Record(Project, Path, IsSkill, File);
    }

    fn Record(Project: &mut Project, Path: &str, IsSkill: bool, File: std::fs::File) {
        let mut Bytes = Vec::new();
        if File
            .take((FileBytes + 1) as u64)
            .read_to_end(&mut Bytes)
            .is_err()
        {
            Project.Files.push(Report(Path, "Unavailable"));
            return;
        }
        if Bytes.len() > FileBytes {
            Project.Files.push(Report(Path, "TooLarge"));
            return;
        }
        let mut Record = SettingsFile {
            Path: Path.into(),
            Sha256: Some(Digest(&Bytes)),
            Error: None,
            Skill: None,
        };
        match String::from_utf8(Bytes) {
            Ok(Text) if !Text.contains('\0') && !Text.trim().is_empty() => {
                if IsSkill {
                    match Skill(&Text) {
                        Some(Definition) if !Project.Skills.contains_key(&Definition.Id) => {
                            Record.Skill = Some(Definition.Id.clone());
                            Project.Skills.insert(Definition.Id.clone(), Definition);
                        }
                        _ => Record.Error = Some("InvalidSkill".into()),
                    }
                } else {
                    Project
                        .Instructions
                        .push(Instruction("Workspace", Path, 1, Text));
                }
            }
            _ => Record.Error = Some("InvalidText".into()),
        }
        Project.Files.push(Record);
    }

    fn SkillNames(&self) -> std::result::Result<Vec<String>, &'static str> {
        let Dir = match self
            .OpenChecked(Directory, true)
            .map_err(|_| "Unavailable")?
        {
            Ok(Dir) => Dir,
            Err(rustix::io::Errno::NOENT) => return Ok(Vec::new()),
            Err(_) => return Err("Unavailable"),
        };
        let mut Names = Vec::new();
        for Entry in rustix::fs::Dir::read_from(&Dir).map_err(|_| "Unavailable")? {
            let Entry = Entry.map_err(|_| "Unavailable")?;
            let Name = Entry.file_name().to_str().map_err(|_| "InvalidName")?;
            if matches!(Name, "." | "..") {
                continue;
            }
            if Names.len() >= 1024 {
                return Err("DirectoryLimit");
            }
            Names.push(Name.to_owned());
        }
        Names.sort();
        Ok(Names)
    }

    /// The instruction files `Request` names, in the workspace and, when it
    /// asks, its ancestor folders, and the workspace's skills.
    pub fn ProjectSettings(&self, Request: &ProjectFileRequest) -> Project {
        let mut Project = Project::default();
        let Home = std::env::var_os("HOME").map(std::path::PathBuf::from);
        let Names: Vec<&String> = Request
            .Names
            .iter()
            .filter(|Name| ArmillaryServerPorts::ProjectFiles::PlainName(Name))
            .collect();
        for (Prefix, Folder) in ArmillaryServerPorts::ProjectFiles::Folders(
            &self.Path,
            Request.Ancestors == Some(true),
            Home.as_deref(),
        ) {
            for Name in &Names {
                if Prefix.is_empty() {
                    self.ProjectFile(&mut Project, Name, false);
                    continue;
                }
                let Label = format!("{Prefix}{Name}");
                match AncestorFile(&Folder.join(Name)) {
                    None => {}
                    Some(Ok(File)) => Self::Record(&mut Project, &Label, false, File),
                    Some(Err(_)) => Project.Files.push(Report(&Label, "Unavailable")),
                }
            }
        }
        match self.SkillNames() {
            Ok(Names) => {
                let mut Count = 0;
                for Name in Names {
                    if Count == SkillCount {
                        Project.Files.push(Report(Directory, "SkillLimit"));
                        break;
                    }
                    let Before = Project.Files.len();
                    self.ProjectFile(&mut Project, &format!("{Directory}/{Name}/SKILL.md"), true);
                    Count += Project.Files.len() - Before;
                }
            }
            Err(Reason) => Project.Files.push(Report(Directory, Reason)),
        }
        Project
    }
}

#[test]
fn FilesAreBoundedTextUnderTheRootAndCannotGrantAnything() {
    let Dir = tempfile::tempdir().unwrap();
    let Root = Dir.path();
    let Workspace = Workspace::Open(Root).unwrap();
    std::fs::write(Root.join("AGENTS.md"), vec![b'a'; FileBytes + 1]).unwrap();
    std::fs::write(Root.join("ARMILLARY.md"), [0xff]).unwrap();
    std::os::unix::fs::symlink("/etc/hosts", Root.join("ARMILLARY.local.md")).unwrap();
    for (Folder, Name) in [("bad", "*"), ("ok", "review")] {
        let Path = Root.join(Directory).join(Folder);
        std::fs::create_dir_all(&Path).unwrap();
        std::fs::write(Path.join("SKILL.md"),format!("---\nname: {Name}\ndescription: Review\nallowed-tools: Exec\ncapabilities: all\n---\nOnly text.")).unwrap();
    }
    let Project = Workspace.ProjectSettings(&ProjectFileRequest {
        Names: ArmillaryServerPorts::Layers::DefaultProjectFiles
            .map(String::from)
            .to_vec(),
        Ancestors: None,
    });
    assert_eq!(
        Project
            .Files
            .iter()
            .filter_map(|File| File.Error.as_deref())
            .collect::<Vec<_>>(),
        ["TooLarge", "InvalidText", "Unavailable", "InvalidSkill"]
    );
    assert!(Project.Instructions.is_empty());
    assert_eq!(Project.Skills.len(), 1);
    assert_eq!(Project.Skills["review"].Content.trim(), "Only text.");
}
