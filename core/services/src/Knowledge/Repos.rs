//! Projects of a GitLab service. The Host keeps a shallow clone of each project
//! a knowledge base selects, of its wiki and of its snippets, and writes the
//! text files of their latest commit to a copy that knowledge bases search as
//! notes. Files that are binary, large, of dependencies, locks or generated
//! stay out of the copy.
use super::*;
use crate::Notes::Blocking;
use ArmillaryDrivers::Capabilities::{
    GitLab, GitLabProject, NoteSelection, NoteSource, SnippetFolder, WikiFolder,
};
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::io::{BufRead, BufReader, Read as _, Write as _};
use std::process::{Command, Stdio};
use std::sync::RwLock;
use tokio::time::Instant;

/// How often the services to copy are read.
const Scan: Duration = Duration::from_secs(5);
/// How long a copy stands before its projects are asked for new commits, and
/// how long after one that failed.
const Refresh: Duration = Duration::from_secs(300);
const Retry: Duration = Duration::from_secs(60);
/// Bytes of the largest file a copy holds, and files of one project at most.
const FileBytes: u64 = 1_048_576;
const FileCount: usize = 50_000;
/// How long one git command may take.
const GitLimit: Duration = Duration::from_secs(900);
/// The record of a copy, hidden from those who read notes.
const RecordName: &str = ".repos.json";
/// The clones, hidden from those who read notes.
const Clones: &str = ".git";
/// Folders whose files are those of dependencies.
const Dependencies: &[&str] = &["node_modules", "vendor", "third_party", "bower_components"];
/// Files that lock dependencies.
const Locks: &[&str] = &[
    "Cargo.lock",
    "package-lock.json",
    "npm-shrinkwrap.json",
    "yarn.lock",
    "pnpm-lock.yaml",
    "bun.lockb",
    "poetry.lock",
    "Pipfile.lock",
    "uv.lock",
    "Gemfile.lock",
    "composer.lock",
    "go.sum",
    "flake.lock",
    "packages.lock.json",
];

/// What a copy holds.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Record {
    /// Whether every selected project was copied at least once.
    pub Whole: bool,
    /// By the folder of the copy that holds them.
    pub Copies: BTreeMap<String, Copied>,
}
/// One repository in the copy.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Copied {
    /// The project it is of, by its path.
    pub Project: String,
    /// The commit copied; empty for a repository without one.
    pub Commit: String,
    /// The blob of each file copied, by its path in the repository.
    pub Files: BTreeMap<String, String>,
    /// How many files were left out, by why.
    pub Skipped: BTreeMap<String, u64>,
    pub Synced: String,
}
impl Record {
    /// The repository a file of the copy is in, and its path there.
    pub fn Locate<'a>(&'a self, Path: &'a str) -> Option<(&'a str, &'a Copied, &'a str)> {
        self.Copies
            .iter()
            .filter_map(|(Folder, Copied)| {
                let Rest = Path.strip_prefix(Folder.as_str())?.strip_prefix('/')?;
                Some((Folder.as_str(), Copied, Rest))
            })
            .max_by_key(|(Folder, _, _)| Folder.len())
    }
}
/// The address of lines of a file of a copy on the service.
pub(crate) fn Address(
    Endpoint: &str,
    Record: &Record,
    Path: &str,
    Lines: Option<(u64, u64)>,
) -> Option<String> {
    let (Folder, Copied, Rest) = Record.Locate(Path)?;
    let Base = Endpoint.trim_end_matches('/');
    let Project = &Copied.Project;
    if Folder.starts_with(WikiFolder) {
        let Page = Rest.rsplit_once('.').map_or(Rest, |(Stem, _)| Stem);
        return Some(format!("{Base}/{Project}/-/wikis/{Page}"));
    }
    if Folder.starts_with(SnippetFolder) {
        let Id = Folder.rsplit('/').next()?;
        return Some(format!("{Base}/{Project}/-/snippets/{Id}"));
    }
    let Anchor = Lines.map_or(String::new(), |(Start, End)| format!("#L{Start}-{End}"));
    Some(format!(
        "{Base}/{Project}/-/blob/{}/{Rest}{Anchor}",
        Copied.Commit
    ))
}
pub(crate) fn Read(Root: &Path) -> Record {
    std::fs::read(Root.join(RecordName))
        .ok()
        .and_then(|Bytes| serde_json::from_slice(&Bytes).ok())
        .unwrap_or_default()
}

/// What the knowledge bases of one service select: projects and groups, each
/// with whether its wiki and its snippets are wanted.
#[derive(Clone, Default, PartialEq, Serialize)]
struct Wanted {
    Projects: BTreeMap<String, (bool, bool)>,
    Groups: BTreeMap<String, (bool, bool)>,
}
impl Wanted {
    fn Add(&mut self, Selection: &NoteSelection) {
        for (Paths, Held) in [
            (&Selection.Projects, &mut self.Projects),
            (&Selection.Groups, &mut self.Groups),
        ] {
            for Path in Paths {
                let Flags = Held.entry(Path.clone()).or_default();
                Flags.0 |= Selection.Wiki;
                Flags.1 |= Selection.Snippets;
            }
        }
    }
}
/// How the copy of one service stands.
struct Standing {
    Key: String,
    Due: Instant,
    Error: Option<String>,
}
pub(crate) struct Repos {
    Directory: PathBuf,
    /// By instance ID.
    Standings: RwLock<BTreeMap<String, Standing>>,
}
/// The name of a copy: that of the service it is of.
fn Key(Instance: &BackendInstance) -> String {
    ArmillaryServerPorts::StableJson::Digest(&json!([Instance.Id, Instance.Endpoint]))
}
fn Storage(Error: impl std::fmt::Display) -> Fault {
    Fault::New("Knowledge.Storage", Error.to_string())
}
impl Repos {
    pub fn New(DataDir: &Path) -> Self {
        Self {
            Directory: DataDir.join("knowledge-repos"),
            Standings: RwLock::default(),
        }
    }
    /// Where the copy of a service is kept.
    pub fn Root(&self, Instance: &BackendInstance) -> PathBuf {
        self.Directory.join(Key(Instance))
    }
    /// Whether a copy can be searched, or why it cannot.
    pub fn Ready(&self, Instance: &BackendInstance) -> Result<bool> {
        if Read(&self.Root(Instance)).Whole {
            return Ok(true);
        }
        match self.Error(&Instance.Id) {
            Some(Code) => Err(Fault::New(
                &Code,
                "The projects of this service could not be copied",
            )),
            None => Ok(false),
        }
    }
    /// Why the copy of a service last failed.
    pub fn Error(&self, Instance: &str) -> Option<String> {
        self.Standings
            .read()
            .expect("never poisoned")
            .get(Instance)
            .and_then(|Standing| Standing.Error.clone())
    }
    /// What each repository of a copy holds.
    pub fn Observe(Root: &Path) -> Vec<Value> {
        Read(Root)
            .Copies
            .iter()
            .map(|(Folder, Copied)| {
                json!({
                    "Folder":Folder,
                    "Project":Copied.Project,
                    "Commit":Copied.Commit,
                    "Files":Copied.Files.len(),
                    "Skipped":Copied.Skipped,
                    "Synced":Copied.Synced,
                })
            })
            .collect()
    }
}

impl MemoryService {
    pub(crate) fn StartRepos(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        self.Tasks.spawn(async move {
            let mut Timer = tokio::time::interval(Scan);
            Timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {biased; _=Shutdown.cancelled()=>return, _=Timer.tick()=>{}}
                let Some(Memory) = Weak.upgrade() else { return };
                let Result = tokio::select! {
                    biased;
                    _=Shutdown.cancelled()=>return,
                    Result=Memory.FollowRepos()=>Result,
                };
                if let Err(Error) = Result {
                    eprintln!("Knowledge repositories: {}", Error.Code);
                }
            }
        });
    }
    /// Copies the services whose copy is due, and removes the copies of
    /// services that are gone.
    async fn FollowRepos(&self) -> Result<()> {
        let mut Newest: BTreeMap<String, BackendInstance> = BTreeMap::new();
        for Body in self.Store.Configs("Instances").await? {
            if Body["Driver"] != GitLab::Id {
                continue;
            }
            let Instance: BackendInstance = serde_json::from_value(Body)
                .map_err(|_| Fault::New("Config.Invalid", "Stored instance is invalid"))?;
            if Newest
                .get(&Instance.Id)
                .is_none_or(|Held| Held.Revision < Instance.Revision)
            {
                Newest.insert(Instance.Id.clone(), Instance);
            }
        }
        // What the newest revision of each base selects.
        let mut Bindings: BTreeMap<String, CapabilityBinding> = BTreeMap::new();
        for Body in self.Store.Configs("CapabilityBindings").await? {
            let Ok(Binding) = serde_json::from_value::<CapabilityBinding>(Body) else {
                continue;
            };
            if Binding.Capability.Id == CapabilityRouting::Retrieval
                && Newest.contains_key(&Binding.Instance.Id)
                && Bindings
                    .get(&Binding.Id)
                    .is_none_or(|Held| Held.Revision < Binding.Revision)
            {
                Bindings.insert(Binding.Id.clone(), Binding);
            }
        }
        let mut Wants: BTreeMap<String, Wanted> = BTreeMap::new();
        for Binding in Bindings.values() {
            if let Ok(Selection) = NoteSelection::Parse(&Binding.Parameters) {
                Wants
                    .entry(Binding.Instance.Id.clone())
                    .or_default()
                    .Add(&Selection);
            }
        }
        let Repos = &self.Notes.Repos;
        let Now = Instant::now();
        let Due: Vec<(BackendInstance, Wanted)> = {
            let mut Standings = Repos.Standings.write().expect("never poisoned");
            Standings.retain(|Id, _| Newest.contains_key(Id));
            Newest
                .values()
                .filter_map(|Instance| {
                    let Wanted = match Wants.remove(&Instance.Id) {
                        Some(Explicit) => Explicit,
                        // An unselected repository has no requested copies.
                        None => Default::default(),
                    };
                    // A change of the instance or of what is selected is followed at once.
                    let Key = ArmillaryServerPorts::StableJson::Digest(&json!([
                        Key(Instance),
                        Instance.Revision,
                        Wanted
                    ]));
                    let Standing = Standings.entry(Instance.Id.clone()).or_insert(Standing {
                        Key: String::new(),
                        Due: Now,
                        Error: None,
                    });
                    if Standing.Key != Key {
                        Standing.Key = Key;
                        Standing.Due = Now;
                    }
                    (Standing.Due <= Now).then(|| (Instance.clone(), Wanted))
                })
                .collect()
        };
        let Kept: BTreeSet<String> = Newest.values().map(Key).collect();
        let Directory = Repos.Directory.clone();
        Blocking(move || -> std::io::Result<()> {
            let Ok(Entries) = std::fs::read_dir(Directory) else {
                return Ok(());
            };
            for Entry in Entries {
                let Entry = Entry?;
                if !Kept.contains(Entry.file_name().to_string_lossy().as_ref()) {
                    std::fs::remove_dir_all(Entry.path())?;
                }
            }
            Ok(())
        })
        .await?
        .map_err(Storage)?;
        for (Instance, Wanted) in Due {
            let Result = self.CopyRepos(&Instance, &Wanted).await;
            let mut Standings = Repos.Standings.write().expect("never poisoned");
            if let Some(Standing) = Standings.get_mut(&Instance.Id) {
                Standing.Due = Instant::now() + if Result.is_ok() { Refresh } else { Retry };
                Standing.Error = Result.err().map(|Error| Error.Code);
            }
        }
        Ok(())
    }
    /// Brings the copy of one service in step with the projects its bases select.
    async fn CopyRepos(&self, Instance: &BackendInstance, Wanted: &Wanted) -> Result<()> {
        let GitLab = GitLab {
            Transport: self.Driver.Transport.clone(),
        };
        let Token = GitLab.Token(Instance).await?;
        let mut Projects: BTreeMap<String, (GitLabProject, bool, bool)> = BTreeMap::new();
        let mut Merge = |Project: GitLabProject, (Wiki, Snippets): (bool, bool)| {
            let Entry = Projects
                .entry(Project.Path.clone())
                .or_insert((Project, false, false));
            Entry.1 |= Wiki;
            Entry.2 |= Snippets;
        };
        for (Path, Flags) in &Wanted.Projects {
            if let Some(Project) = GitLab.Project(Instance, Path).await? {
                Merge(Project, *Flags);
            }
        }
        for (Group, Flags) in &Wanted.Groups {
            for Project in GitLab.GroupProjects(Instance, Group).await? {
                Merge(Project, *Flags);
            }
        }
        // Each repository to copy: its folder in the copy, its address and its project.
        let mut Repositories: Vec<(String, String, String)> = vec![];
        for (Path, (Project, Wiki, Snippets)) in &Projects {
            if Project.Branch.is_some() {
                Repositories.push((Path.clone(), GitLab::Remote(Instance, Path), Path.clone()));
            }
            if *Wiki && Project.Wiki {
                Repositories.push((
                    format!("{WikiFolder}/{Path}"),
                    GitLab::Remote(Instance, &format!("{Path}.wiki")),
                    Path.clone(),
                ));
            }
            if *Snippets && Project.Snippets {
                for Snippet in GitLab.Snippets(Instance, Project.Id).await? {
                    Repositories.push((
                        format!("{SnippetFolder}/{Path}/{}", Snippet.Id),
                        GitLab::Remote(Instance, &format!("{Path}/snippets/{}", Snippet.Id)),
                        Path.clone(),
                    ));
                }
            }
        }
        let Root = self.Notes.Repos.Root(Instance);
        let Header = format!(
            "Authorization: Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("oauth2:{Token}"))
        );
        let mut Record = {
            let Root = Root.clone();
            Blocking(move || std::fs::create_dir_all(Root.join(Clones)).map(|()| Read(&Root)))
                .await?
                .map_err(Storage)?
        };
        // What no base selects any more leaves the copy.
        let Folders: BTreeSet<String> = Repositories
            .iter()
            .map(|(Folder, _, _)| Folder.clone())
            .collect();
        let Gone: Vec<String> = Record
            .Copies
            .keys()
            .filter(|Folder| !Folders.contains(*Folder))
            .cloned()
            .collect();
        for Folder in Gone {
            let Prior = Record.Copies.remove(&Folder).unwrap_or_default();
            let Base = Root.clone();
            Blocking(move || Remove(&Base, &Folder, &Prior))
                .await?
                .map_err(Storage)?;
        }
        let mut Failure = None;
        for (Folder, Remote, Project) in Repositories {
            let Prior = Record.Copies.get(&Folder).cloned();
            let (Base, Name, Header) = (Root.clone(), Folder.clone(), Header.clone());
            let Copied =
                Blocking(move || CopyRepository(&Base, &Name, &Remote, &Project, &Header, Prior))
                    .await?;
            match Copied {
                Ok(Copied) => {
                    Record.Copies.insert(Folder, Copied);
                    self.RecordRepos(&Root, &Record).await?;
                }
                Err(Error) => {
                    eprintln!("Knowledge repository {Folder}: {Error}");
                    Failure = Some(Fault::New(
                        "Knowledge.RepositoryUnavailable",
                        Error.to_string(),
                    ));
                }
            }
        }
        Record.Whole = true;
        self.RecordRepos(&Root, &Record).await?;
        Failure.map_or(Ok(()), Err)
    }
    async fn RecordRepos(&self, Root: &Path, Record: &Record) -> Result<()> {
        let Root = Root.to_owned();
        let Bytes = serde_json::to_vec(Record).map_err(Storage)?;
        Blocking(move || {
            let Temporary = Root.join(format!("{RecordName}.new"));
            std::fs::write(&Temporary, Bytes)?;
            std::fs::rename(Temporary, Root.join(RecordName))
        })
        .await?
        .map_err(Storage)
    }
}

/// Where the clone of a repository is kept.
fn Mirror(Root: &Path, Folder: &str) -> PathBuf {
    Root.join(Clones).join(format!(
        "{}.git",
        ArmillaryServerPorts::Digest(Folder.as_bytes())
    ))
}
/// Removes a repository from the copy: its files and its clone.
fn Remove(Root: &Path, Folder: &str, Prior: &Copied) -> std::io::Result<()> {
    for Path in Prior.Files.keys() {
        Delete(&Root.join(Folder), Path)?;
    }
    let Directory = Root.join(Folder);
    if Directory.exists() {
        std::fs::remove_dir_all(&Directory)?;
    }
    let Mirror = Mirror(Root, Folder);
    if Mirror.exists() {
        std::fs::remove_dir_all(Mirror)?;
    }
    Ok(())
}
/// Deletes a file and the folders it leaves empty.
fn Delete(Base: &Path, Path: &str) -> std::io::Result<()> {
    let File = Base.join(Path);
    match std::fs::remove_file(&File) {
        Ok(()) => {}
        Err(Error) if Error.kind() == std::io::ErrorKind::NotFound => {}
        Err(Error) => return Err(Error),
    }
    let mut Folder = File.parent();
    while let Some(Directory) = Folder.filter(|Directory| *Directory != Base) {
        if std::fs::remove_dir(Directory).is_err() {
            break;
        }
        Folder = Directory.parent();
    }
    Ok(())
}

/// A git command that reads the service, with the token as a header that is
/// neither in its address nor in the clone's configuration.
fn Git(Header: Option<&str>) -> Command {
    let mut Command = Command::new("git");
    Command
        .arg("--no-pager")
        .args([
            "-c",
            "credential.helper=",
            "-c",
            "core.askPass=",
            "-c",
            "gc.auto=0",
        ])
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_LFS_SKIP_SMUDGE", "1")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .stdin(Stdio::null());
    if let Some(Header) = Header {
        Command
            .env("GIT_CONFIG_COUNT", "1")
            .env("GIT_CONFIG_KEY_0", "http.extraHeader")
            .env("GIT_CONFIG_VALUE_0", Header);
    }
    Command
}
/// Runs a command to its end within the time of one git command, with what
/// it writes to its input.
fn Run(mut Command: Command, Input: Option<Vec<u8>>) -> std::io::Result<Vec<u8>> {
    Command.stdout(Stdio::piped()).stderr(Stdio::piped());
    if Input.is_some() {
        Command.stdin(Stdio::piped());
    }
    let mut Child = Command.spawn()?;
    let Writer = Input
        .zip(Child.stdin.take())
        .map(|(Input, mut Stdin)| std::thread::spawn(move || Stdin.write_all(&Input)));
    let mut Stdout = Child.stdout.take().expect("piped");
    let mut Stderr = Child.stderr.take().expect("piped");
    let Reader = std::thread::spawn(move || {
        let mut Bytes = vec![];
        Stdout.read_to_end(&mut Bytes).map(|_| Bytes)
    });
    let Errors = std::thread::spawn(move || {
        let mut Bytes = vec![];
        if Stderr.read_to_end(&mut Bytes).is_err() {
            eprintln!("Git worker cleanup failed");
        }
        Bytes
    });
    let Deadline = std::time::Instant::now() + GitLimit;
    let Status = loop {
        if let Some(Status) = Child.try_wait()? {
            break Status;
        }
        if std::time::Instant::now() > Deadline {
            if Child.kill().is_err() {
                eprintln!("Git worker cleanup failed");
            }
            if Child.wait().is_err() {
                eprintln!("Git worker cleanup failed");
            }
            return Err(std::io::Error::other("git did not finish in time"));
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    if let Some(Writer) = Writer
        && Writer.join().is_err()
    {
        eprintln!("Git worker cleanup failed");
    }
    let Output = Reader
        .join()
        .map_err(|_| std::io::Error::other("git output was lost"))??;
    let Errors = Errors
        .join()
        .map_err(|_| std::io::Error::other("Git diagnostic reader failed"))?;
    if !Status.success() {
        let Message = String::from_utf8_lossy(&Errors);
        let Message = Message.trim();
        return Err(std::io::Error::other(if Message.is_empty() {
            format!("git exited with {Status}")
        } else {
            Message.chars().take(512).collect()
        }));
    }
    Ok(Output)
}
fn Text(Bytes: Vec<u8>) -> String {
    String::from_utf8_lossy(&Bytes).trim().to_owned()
}

/// Why a file of a tree stays out of the copy, before its content is read.
fn Excluded(Path: &str, Mode: &str, Kind: &str) -> Option<&'static str> {
    if Kind != "blob" {
        return Some("Submodule");
    }
    if Mode == "120000" {
        return Some("Link");
    }
    let Names: Vec<&str> = Path.split('/').collect();
    if Names.iter().any(|Name| Name.starts_with('.')) {
        return Some("Hidden");
    }
    if Names[..Names.len() - 1]
        .iter()
        .any(|Name| Dependencies.contains(Name))
    {
        return Some("Dependency");
    }
    let Name = Names[Names.len() - 1];
    if Locks.contains(&Name) {
        return Some("Lock");
    }
    if [".min.js", ".min.css", ".map"]
        .iter()
        .any(|Suffix| Name.ends_with(Suffix))
    {
        return Some("Minified");
    }
    None
}
/// Why a file stays out of the copy, by its content.
fn Unfit(Content: &[u8]) -> Option<&'static str> {
    if Content.starts_with(b"version https://git-lfs.github.com/spec/") {
        return Some("Lfs");
    }
    if Content[..Content.len().min(8000)].contains(&0) || std::str::from_utf8(Content).is_err() {
        return Some("Binary");
    }
    None
}

/// Brings one repository of the copy to the latest commit of its default
/// branch: fetches it when it moved and writes the files that changed.
fn CopyRepository(
    Root: &Path,
    Folder: &str,
    Remote: &str,
    Project: &str,
    Header: &str,
    Prior: Option<Copied>,
) -> std::io::Result<Copied> {
    let Prior = Prior.unwrap_or_default();
    let Directory = Root.join(Folder);
    let mut Listed = Git(Some(Header));
    Listed.args(["ls-remote", "--", Remote, "HEAD"]);
    let Head = Text(Run(Listed, None)?);
    let Head = Head
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_owned();
    let Now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    if Head.is_empty() {
        // A repository without commits, such as a wiki without pages, has no files.
        Remove(Root, Folder, &Prior)?;
        return Ok(Copied {
            Project: Project.to_owned(),
            Synced: Now,
            ..Copied::default()
        });
    }
    if Head == Prior.Commit && Directory.exists() {
        return Ok(Copied {
            Synced: Now,
            ..Prior
        });
    }
    let Clone = Mirror(Root, Folder);
    Fetch(&Clone, Remote, Header)?;
    let Local = |Args: &[&str], Input: Option<Vec<u8>>| {
        let mut Command = Git(None);
        Command.arg("-C").arg(&Clone).args(Args);
        Run(Command, Input)
    };
    let Fetched = Local(
        &["rev-parse", "--verify", "--quiet", "FETCH_HEAD^{commit}"],
        None,
    )
    .or_else(|_| Local(&["rev-parse", "--verify", "--quiet", "HEAD^{commit}"], None))?;
    let Commit = Text(Fetched);
    // The files of the commit, without reading any blob.
    let Tree = Local(&["ls-tree", "-r", "-z", "--full-tree", &Commit], None)?;
    let mut Entries: Vec<(String, String)> = vec![];
    let mut Skipped: BTreeMap<String, u64> = BTreeMap::new();
    let mut Skip = |Why: &str| *Skipped.entry(Why.to_owned()).or_default() += 1;
    for Line in Tree
        .split(|Byte| *Byte == 0)
        .filter(|Line| !Line.is_empty())
    {
        let Line = String::from_utf8_lossy(Line);
        let Some((Head, Path)) = Line.split_once('\t') else {
            continue;
        };
        let Fields: Vec<&str> = Head.split(' ').collect();
        let [Mode, Kind, Blob] = Fields[..] else {
            continue;
        };
        match Excluded(Path, Mode, Kind) {
            Some("Hidden") => {}
            Some(Why) => Skip(Why),
            None => Entries.push((Path.to_owned(), Blob.to_owned())),
        }
    }
    // Blobs the clone holds: those left out by the filter are large.
    let Held = HeldBlobs(&Text(Local(
        &[
            "cat-file",
            "--batch-check=%(objectname) %(objecttype) %(objectsize)",
            "--batch-all-objects",
            "--unordered",
        ],
        None,
    )?));
    Entries.retain(|(_, Blob)| {
        let Small = Held.get(Blob).is_some_and(|Size| *Size < FileBytes);
        if !Small {
            Skip("Large");
        }
        Small
    });
    // Files the repository marks as generated or as another's.
    if !Entries.is_empty() {
        let Paths: Vec<u8> = Entries
            .iter()
            .flat_map(|(Path, _)| Path.bytes().chain([0]))
            .collect();
        let Source = format!("--source={Commit}");
        let Marked = Local(
            &[
                "check-attr",
                "-z",
                &Source,
                "--stdin",
                "linguist-generated",
                "linguist-vendored",
            ],
            Some(Paths),
        )?;
        let Fields: Vec<&[u8]> = Marked.split(|Byte| *Byte == 0).collect();
        let Generated: BTreeSet<String> = Fields
            .chunks(3)
            .filter(|Triple| Triple.len() == 3 && matches!(Triple[2], b"set" | b"true"))
            .map(|Triple| String::from_utf8_lossy(Triple[0]).into_owned())
            .collect();
        Entries.retain(|(Path, _)| {
            let Kept = !Generated.contains(Path);
            if !Kept {
                Skip("Generated");
            }
            Kept
        });
    }
    if Entries.len() > FileCount {
        for _ in FileCount..Entries.len() {
            Skip("Count");
        }
        Entries.truncate(FileCount);
    }
    // Files that changed are read and written; the others stay as they are.
    let Changed: Vec<&(String, String)> = Entries
        .iter()
        .filter(|(Path, Blob)| {
            Prior.Files.get(Path) != Some(Blob) || !Directory.join(Path).exists()
        })
        .collect();
    let mut Files: BTreeMap<String, String> = Entries
        .iter()
        .filter(|(Path, Blob)| Prior.Files.get(Path) == Some(Blob) && Directory.join(Path).exists())
        .cloned()
        .collect();
    if !Changed.is_empty() {
        let mut Command = Git(None);
        Command
            .arg("-C")
            .arg(&Clone)
            .args(["cat-file", "--batch"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut Child = Command.spawn()?;
        let mut Stdin = Child.stdin.take().expect("piped");
        let Asked: Vec<u8> = Changed
            .iter()
            .flat_map(|(_, Blob)| Blob.bytes().chain(*b"\n"))
            .collect();
        let Writer = std::thread::spawn(move || Stdin.write_all(&Asked));
        let mut Reader = BufReader::new(Child.stdout.take().expect("piped"));
        let Read = (|| -> std::io::Result<()> {
            for (Path, Blob) in &Changed {
                let mut Line = String::new();
                Reader.read_line(&mut Line)?;
                let Size: usize = match Line.split_whitespace().collect::<Vec<_>>()[..] {
                    [_, "blob", Size] => Size.parse().map_err(std::io::Error::other)?,
                    _ => return Err(std::io::Error::other(format!("git has no blob {Blob}"))),
                };
                let mut Content = vec![0; Size + 1];
                Reader.read_exact(&mut Content)?;
                Content.truncate(Size);
                match Unfit(&Content) {
                    Some(Why) => {
                        Skip(Why);
                        Delete(&Directory, Path)?;
                    }
                    None => {
                        let File = Directory.join(Path);
                        if let Some(Parent) = File.parent() {
                            std::fs::create_dir_all(Parent)?;
                        }
                        let Temporary = File.with_extension("armillary-new");
                        std::fs::write(&Temporary, &Content)?;
                        std::fs::rename(&Temporary, &File)?;
                        Files.insert(Path.clone(), Blob.clone());
                    }
                }
            }
            Ok(())
        })();
        if Writer.join().is_err() {
            eprintln!("Git worker cleanup failed");
        }
        if Child.kill().is_err() {
            eprintln!("Git worker cleanup failed");
        }
        if Child.wait().is_err() {
            eprintln!("Git worker cleanup failed");
        }
        Read?;
    }
    // Files no longer in the commit, or no longer taken, leave the copy.
    for Path in Prior.Files.keys().filter(|Path| !Files.contains_key(*Path)) {
        Delete(&Directory, Path)?;
    }
    let mut Pruned = Git(None);
    Pruned
        .arg("-C")
        .arg(&Clone)
        .args(["gc", "--quiet", "--prune=now"]);
    // A clone that keeps old objects still copies correctly.
    if Run(Pruned, None).is_err() {
        eprintln!("Git worker cleanup failed");
    }
    Ok(Copied {
        Project: Project.to_owned(),
        Commit,
        Files,
        Skipped,
        Synced: Now,
    })
}

/// Clones the default branch of a repository shallowly into its mirror, or
/// fetches its latest commit when the mirror exists.
fn Fetch(Clone: &Path, Remote: &str, Header: &str) -> std::io::Result<()> {
    if !Clone.join("HEAD").exists() {
        if Clone.exists() {
            std::fs::remove_dir_all(Clone)?;
        }
        let mut Cloned = Git(Some(Header));
        Cloned
            .args([
                "clone",
                "--bare",
                "--quiet",
                "--depth",
                "1",
                "--filter=blob:limit=1m",
                "--no-tags",
                "--single-branch",
                "--",
                Remote,
            ])
            .arg(Clone);
        Run(Cloned, None)?;
    } else {
        let mut Fetched = Git(Some(Header));
        Fetched.arg("-C").arg(Clone).args([
            "fetch",
            "--quiet",
            "--depth",
            "1",
            "--filter=blob:limit=1m",
            "--no-tags",
            "origin",
            "HEAD",
        ]);
        Run(Fetched, None)?;
    }
    Ok(())
}

/// The size of each blob a `cat-file --batch-check` listing names.
fn HeldBlobs(Listing: &str) -> HashMap<String, u64> {
    Listing
        .lines()
        .filter_map(|Line| {
            let mut Fields = Line.split(' ');
            let (Blob, Kind, Size) = (Fields.next()?, Fields.next()?, Fields.next()?);
            if Kind != "blob" {
                return None;
            }
            Some((Blob.to_owned(), Size.parse().ok()?))
        })
        .collect()
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn FilesOfDependenciesLocksAndLinksStayOut() {
        assert_eq!(Excluded("src/main.rs", "100644", "blob"), None);
        assert_eq!(
            Excluded("web/node_modules/a/b.js", "100644", "blob"),
            Some("Dependency")
        );
        assert_eq!(Excluded("Cargo.lock", "100644", "blob"), Some("Lock"));
        assert_eq!(Excluded("a/b.min.js", "100644", "blob"), Some("Minified"));
        assert_eq!(Excluded("link", "120000", "blob"), Some("Link"));
        assert_eq!(Excluded("sub", "160000", "commit"), Some("Submodule"));
        assert_eq!(Excluded(".github/x.yml", "100644", "blob"), Some("Hidden"));
        assert_eq!(
            Unfit(b"version https://git-lfs.github.com/spec/v1\noid"),
            Some("Lfs")
        );
        assert_eq!(Unfit(b"a\0b"), Some("Binary"));
        assert_eq!(Unfit("代码".as_bytes()), None);
    }
    /// Commits the files of `Files` as the whole tree of `Source`.
    fn Commit(Source: &Path, Files: &[(&str, &str)]) {
        let Git = |Args: &[&str]| {
            let Done = std::process::Command::new("git")
                .arg("-C")
                .arg(Source)
                .args([
                    "-c",
                    "user.name=t",
                    "-c",
                    "user.email=t@t",
                    "-c",
                    "commit.gpgsign=false",
                ])
                .args(Args)
                .output()
                .unwrap();
            assert!(
                Done.status.success(),
                "{}",
                String::from_utf8_lossy(&Done.stderr)
            );
        };
        for Entry in std::fs::read_dir(Source).unwrap() {
            let Entry = Entry.unwrap();
            if Entry.file_name() != ".git" {
                let Path = Entry.path();
                if Path.is_dir() {
                    std::fs::remove_dir_all(Path).unwrap();
                } else {
                    std::fs::remove_file(Path).unwrap();
                }
            }
        }
        for (Path, Content) in Files {
            let File = Source.join(Path);
            std::fs::create_dir_all(File.parent().unwrap()).unwrap();
            std::fs::write(File, Content).unwrap();
        }
        Git(&["add", "-A"]);
        Git(&["commit", "-q", "--allow-empty", "-m", "c"]);
    }

    #[test]
    fn ACopyFollowsItsRepositoryWritingOnlyWhatChangedAndRemovingWhatLeft() {
        let Work = tempfile::tempdir().unwrap();
        let Source = Work.path().join("source");
        std::fs::create_dir_all(&Source).unwrap();
        let Init = std::process::Command::new("git")
            .args(["init", "-q", "-b", "main"])
            .arg(&Source)
            .status()
            .unwrap();
        assert!(Init.success());
        let Remote = format!("file://{}", Source.display());
        let Root = Work.path().join("copy");
        let Folder = "Group/Project";
        let Header = "Authorization: Bearer none";
        // A repository without commits has no files.
        let Empty = CopyRepository(&Root, Folder, &Remote, "Group/Project", Header, None).unwrap();
        assert!(Empty.Commit.is_empty() && Empty.Files.is_empty());
        Commit(
            &Source,
            &[
                ("src/lib.rs", "pub fn a() {}\n"),
                ("src/old.rs", "pub fn old() {}\n"),
                ("keep.rs", "pub fn keep() {}\n"),
                ("Cargo.lock", "lock"),
                ("web/node_modules/x/index.js", "x"),
                ("image.bin", "a\0b"),
            ],
        );
        let First = CopyRepository(&Root, Folder, &Remote, "Group/Project", Header, None).unwrap();
        let Directory = Root.join(Folder);
        assert_eq!(
            First.Files.keys().map(String::as_str).collect::<Vec<_>>(),
            ["keep.rs", "src/lib.rs", "src/old.rs"]
        );
        assert_eq!(
            First.Skipped,
            BTreeMap::from([
                ("Binary".to_owned(), 1),
                ("Dependency".to_owned(), 1),
                ("Lock".to_owned(), 1)
            ])
        );
        assert!(!Directory.join("image.bin").exists());
        // The same commit is not copied again.
        std::fs::write(Directory.join("keep.rs"), "untouched").unwrap();
        let Same = CopyRepository(
            &Root,
            Folder,
            &Remote,
            "Group/Project",
            Header,
            Some(First.clone()),
        )
        .unwrap();
        assert_eq!((&Same.Commit, &Same.Files), (&First.Commit, &First.Files));
        Commit(
            &Source,
            &[
                ("src/lib.rs", "pub fn a() { b() }\n"),
                ("keep.rs", "pub fn keep() {}\n"),
                ("src/new/mod.rs", "pub fn new() {}\n"),
            ],
        );
        let Next = CopyRepository(
            &Root,
            Folder,
            &Remote,
            "Group/Project",
            Header,
            Some(First.clone()),
        )
        .unwrap();
        assert_ne!(Next.Commit, First.Commit);
        assert_eq!(
            Next.Files.keys().map(String::as_str).collect::<Vec<_>>(),
            ["keep.rs", "src/lib.rs", "src/new/mod.rs"]
        );
        assert_eq!(
            std::fs::read_to_string(Directory.join("src/lib.rs")).unwrap(),
            "pub fn a() { b() }\n"
        );
        // A file whose blob did not change is left as it is.
        assert_eq!(
            std::fs::read_to_string(Directory.join("keep.rs")).unwrap(),
            "untouched"
        );
        assert!(!Directory.join("src/old.rs").exists());
        assert!(Next.Skipped.is_empty());
        // A repository that leaves the selection leaves no files or clone.
        Remove(&Root, Folder, &Next).unwrap();
        assert!(!Directory.exists());
        assert!(!Mirror(&Root, Folder).exists());
    }

    #[test]
    fn AFileOfTheCopyIsAddressedOnTheService() {
        let mut Record = Record::default();
        Record.Copies.insert(
            "Armillary/Runtime".into(),
            Copied {
                Project: "Armillary/Runtime".into(),
                Commit: "abc".into(),
                ..Copied::default()
            },
        );
        Record.Copies.insert(
            format!("{WikiFolder}/Armillary/Runtime"),
            Copied {
                Project: "Armillary/Runtime".into(),
                ..Copied::default()
            },
        );
        assert_eq!(
            Address(
                "http://g/",
                &Record,
                "Armillary/Runtime/src/a.rs",
                Some((3, 9))
            )
            .as_deref(),
            Some("http://g/Armillary/Runtime/-/blob/abc/src/a.rs#L3-9")
        );
        assert_eq!(
            Address("http://g", &Record, "-wiki/Armillary/Runtime/Home.md", None).as_deref(),
            Some("http://g/Armillary/Runtime/-/wikis/Home")
        );
        assert_eq!(Address("http://g", &Record, "Other/x.rs", None), None);
    }
}
