//! Pages of a service whose search does not read them. The Host keeps a copy
//! of them as Markdown files, which a knowledge base searches as notes.
use super::*;
use crate::Notes::Blocking;
use ArmillaryDrivers::Capabilities::{NoteSource, Notion, NotionEntry, NotionParent};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::sync::RwLock;
use tokio::time::Instant;

/// How often the list of services to copy is read.
const Scan: Duration = Duration::from_secs(5);
/// How long a copy stands before the service is asked for changes, and how
/// long after one that failed.
const Refresh: Duration = Duration::from_secs(300);
const Retry: Duration = Duration::from_secs(60);
/// A service tells when a page changed to the minute: one that changed later
/// than this before it was read is read once more.
const SettledSeconds: i64 = 120;
/// Pages copied between two records of how far a copy is.
const Recorded: usize = 50;
/// Bytes of a title within a file name.
const TitleBytes: usize = 180;
/// The record of a copy, hidden from those who read notes.
const RecordName: &str = ".pages.json";

/// What a copy holds.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Record {
    /// Whether every page was copied at least once.
    Whole: bool,
    Pages: BTreeMap<String, Copied>,
    /// The titles of what the pages lie under at the top, by ID.
    Tops: BTreeMap<String, String>,
    /// What holds each block that holds pages.
    Blocks: BTreeMap<String, NotionParent>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Copied {
    Path: String,
    /// When the page last changed; empty when it may have changed since.
    Edited: String,
}
/// How the copy of one service stands.
struct Standing {
    Key: String,
    Due: Instant,
    Error: Option<String>,
}
pub(crate) struct Pages {
    Directory: PathBuf,
    /// By instance ID.
    Standings: RwLock<BTreeMap<String, Standing>>,
}

/// The name of a copy: that of the service it is of.
fn Key(Instance: &BackendInstance) -> String {
    ArmillaryServerPorts::StableJson::Digest(&json!([Instance.Id, Instance.Endpoint]))
}
/// A title as part of a file name.
fn FileTitle(Title: &str) -> String {
    let Spaced: String = Title
        .chars()
        .map(|Character| {
            if Character.is_control() || "/\\".contains(Character) {
                ' '
            } else {
                Character
            }
        })
        .collect();
    let mut Title = Spaced.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut End = Title.len().min(TitleBytes);
    while !Title.is_char_boundary(End) {
        End -= 1;
    }
    Title.truncate(End);
    Title
}
/// The ID and the title of a copied page, by its path.
pub(crate) fn Named(Path: &str) -> (&str, &str) {
    let Name = Path
        .rsplit('/')
        .next()
        .expect("split always yields at least one field");
    let Stem = Name.strip_suffix(".md").unwrap_or(Name);
    Stem.split_once(' ').unwrap_or((Stem, ""))
}
/// The address of a page.
pub(crate) fn Address(Id: &str) -> String {
    format!("https://app.notion.com/p/{Id}")
}
/// The block a page or table lies in, when what holds that block is not known.
fn UnknownBlock<'a>(
    Entry: &'a NotionEntry,
    Blocks: &'a BTreeMap<String, NotionParent>,
) -> Option<&'a String> {
    let mut Parent = &Entry.Parent;
    for _ in 0..64 {
        match Parent {
            NotionParent::Block(Id) => {
                Parent = match Blocks.get(Id) {
                    Some(Parent) => Parent,
                    None => return Some(Id),
                }
            }
            _ => return None,
        }
    }
    None
}
/// The entry a page lies under at the top of what is shared, itself when
/// nothing shared holds it.
fn Top<'a>(
    Id: &'a str,
    Entries: &HashMap<&'a str, &'a NotionEntry>,
    Blocks: &'a BTreeMap<String, NotionParent>,
) -> &'a str {
    let mut Top = Id;
    for _ in 0..64 {
        let Some(Entry) = Entries.get(Top) else { break };
        let mut Parent = &Entry.Parent;
        for _ in 0..64 {
            let NotionParent::Block(Block) = Parent else {
                break;
            };
            Parent = match Blocks.get(Block) {
                Some(Explicit) => Explicit,
                // An unparented block belongs to the page root.
                None => &NotionParent::Top,
            };
        }
        match Parent {
            NotionParent::Entry(Next) if Entries.contains_key(Next.as_str()) => Top = Next,
            _ => break,
        }
    }
    Top
}
fn Read(Root: &Path) -> Record {
    std::fs::read(Root.join(RecordName))
        .ok()
        .and_then(|Bytes| serde_json::from_slice(&Bytes).ok())
        .unwrap_or_default()
}
/// Writes a file that is either absent or whole.
fn Place(Root: &Path, Path: &str, Content: &[u8]) -> std::io::Result<()> {
    let Target = Root.join(Path);
    if let Some(Parent) = Target.parent() {
        std::fs::create_dir_all(Parent)?;
    }
    let Staged = Root.join(".staged");
    std::fs::write(&Staged, Content)?;
    std::fs::rename(Staged, Target)
}
fn Storage(Error: impl std::fmt::Display) -> Fault {
    Fault::New("Notes.Unreadable", Error.to_string())
}

impl Pages {
    pub fn New(DataDir: &Path) -> Self {
        Self {
            Directory: DataDir.join("knowledge-pages"),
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
                "The pages of this service could not be read",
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
    /// The titles of what the pages of a copy lie under.
    pub fn Tops(Root: &Path) -> BTreeMap<String, String> {
        Read(Root).Tops
    }
}

impl MemoryService {
    pub(crate) fn StartPages(self: &Arc<Self>) {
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
                    Result=Memory.FollowPages()=>Result,
                };
                if let Err(Error) = Result {
                    eprintln!("Knowledge pages: {}", Error.Code);
                }
            }
        });
    }
    /// Copies the services whose copy is due, and removes the copies of
    /// services that are gone.
    async fn FollowPages(&self) -> Result<()> {
        let mut Newest: BTreeMap<String, BackendInstance> = BTreeMap::new();
        for Body in self.Store.Configs("Instances").await? {
            if Body["Driver"] != Notion::Id {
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
        let Pages = &self.Notes.Pages;
        let Now = Instant::now();
        let Due: Vec<_> = {
            let mut Standings = Pages.Standings.write().expect("never poisoned");
            Standings.retain(|Id, _| Newest.contains_key(Id));
            Newest
                .values()
                .filter(|Instance| {
                    // A change of the instance, such as its credential, is followed at once.
                    let Key = format!("{}@{}", Key(Instance), Instance.Revision);
                    let Standing = Standings.entry(Instance.Id.clone()).or_insert(Standing {
                        Key: String::new(),
                        Due: Now,
                        Error: None,
                    });
                    if Standing.Key != Key {
                        Standing.Key = Key;
                        Standing.Due = Now;
                    }
                    Standing.Due <= Now
                })
                .collect()
        };
        let Wanted: BTreeSet<String> = Newest.values().map(Key).collect();
        let Directory = Pages.Directory.clone();
        Blocking(move || -> std::io::Result<()> {
            let Ok(Entries) = std::fs::read_dir(Directory) else {
                return Ok(());
            };
            for Entry in Entries {
                let Entry = Entry?;
                if !Wanted.contains(Entry.file_name().to_string_lossy().as_ref()) {
                    std::fs::remove_dir_all(Entry.path())?;
                }
            }
            Ok(())
        })
        .await?
        .map_err(Storage)?;
        for Instance in Due {
            let Result = self.CopyPages(Instance).await;
            let mut Standings = Pages.Standings.write().expect("never poisoned");
            if let Some(Standing) = Standings.get_mut(&Instance.Id) {
                Standing.Due = Instant::now() + if Result.is_ok() { Refresh } else { Retry };
                Standing.Error = Result.err().map(|Error| Error.Code);
            }
        }
        Ok(())
    }
    /// Brings the copy of one service in step with it.
    async fn CopyPages(&self, Instance: &BackendInstance) -> Result<()> {
        let Notion = Notion {
            Transport: self.Driver.Transport.clone(),
        };
        let Root = self.Notes.Pages.Root(Instance);
        let (Entries, Complete) = Notion.List(Instance).await?;
        let mut Record = {
            let Root = Root.clone();
            Blocking(move || std::fs::create_dir_all(&Root).map(|()| Read(&Root)))
                .await?
                .map_err(Storage)?
        };
        for Entry in &Entries {
            while let Some(Block) = UnknownBlock(Entry, &Record.Blocks).cloned() {
                let Parent = Notion.Block(Instance, &Block).await?;
                Record.Blocks.insert(Block, Parent);
            }
        }
        let ById: HashMap<&str, &NotionEntry> = Entries
            .iter()
            .map(|Entry| (Entry.Id.as_str(), Entry))
            .collect();
        let Blocks = Record.Blocks.clone();
        let mut Tops = BTreeMap::new();
        let mut Written = 0;
        for Entry in Entries.iter().filter(|Entry| Entry.Page) {
            let Top = Top(&Entry.Id, &ById, &Blocks);
            let Title = FileTitle(&Entry.Title);
            let Path = format!("{Top}/{} {Title}", Entry.Id);
            let Path = format!("{}.md", Path.trim_end());
            Tops.insert(
                Top.to_owned(),
                ById.get(Top).map_or(String::new(), |Top| Top.Title.clone()),
            );
            let Prior = Record.Pages.get(&Entry.Id).cloned();
            let Held = Prior.as_ref().is_some_and(|Prior| {
                Prior.Path == Path && !Entry.Edited.is_empty() && Prior.Edited == Entry.Edited
            });
            if Held
                && tokio::fs::try_exists(Root.join(&Path))
                    .await
                    .unwrap_or(false)
            {
                continue;
            }
            let Some(Text) = Notion.Read(Instance, Entry).await? else {
                continue;
            };
            let (Folder, Name) = (Root.clone(), Path.clone());
            Blocking(move || {
                Place(&Folder, &Name, Text.as_bytes())?;
                match Prior {
                    Some(Prior) if Prior.Path != Name => Removed(&Folder, &Prior.Path),
                    _ => Ok(()),
                }
            })
            .await?
            .map_err(Storage)?;
            let Settled = chrono::DateTime::parse_from_rfc3339(&Entry.Edited).is_ok_and(|Edited| {
                chrono::Utc::now().timestamp() - Edited.timestamp() > SettledSeconds
            });
            Record.Pages.insert(
                Entry.Id.clone(),
                Copied {
                    Path,
                    Edited: if Settled {
                        Entry.Edited.clone()
                    } else {
                        String::new()
                    },
                },
            );
            Written += 1;
            if Written % Recorded == 0 {
                self.RecordPages(&Root, &Record).await?;
            }
        }
        if Complete {
            // What is no longer shared leaves the copy.
            let Gone: Vec<_> = Record
                .Pages
                .extract_if(.., |Id, _| {
                    ById.get(Id.as_str()).is_none_or(|Entry| !Entry.Page)
                })
                .map(|(_, Copied)| Copied.Path)
                .collect();
            let Folder = Root.clone();
            Blocking(move || Gone.iter().try_for_each(|Path| Removed(&Folder, Path)))
                .await?
                .map_err(Storage)?;
        }
        Record.Tops = Tops;
        Record.Whole = true;
        self.RecordPages(&Root, &Record).await
    }
    async fn RecordPages(&self, Root: &Path, Record: &Record) -> Result<()> {
        let Root = Root.to_owned();
        let Bytes = serde_json::to_vec(Record).map_err(Storage)?;
        Blocking(move || Place(&Root, RecordName, &Bytes))
            .await?
            .map_err(Storage)
    }
}
fn Removed(Root: &Path, Path: &str) -> std::io::Result<()> {
    match std::fs::remove_file(Root.join(Path)) {
        Err(Error) if Error.kind() != std::io::ErrorKind::NotFound => Err(Error),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn Entry(Id: &str, Parent: NotionParent) -> NotionEntry {
        NotionEntry {
            Id: Id.into(),
            Title: Id.into(),
            Edited: String::new(),
            Parent,
            Page: true,
            Row: false,
        }
    }
    #[test]
    fn APageLiesUnderTheTopmostEntryThatHoldsIt() {
        let Entries = [
            Entry("top", NotionParent::Entry("unshared".into())),
            Entry("Child", NotionParent::Block("toggle".into())),
            Entry("leaf", NotionParent::Entry("Child".into())),
            Entry("Loop", NotionParent::Entry("Loop".into())),
        ];
        let ById: HashMap<_, _> = Entries
            .iter()
            .map(|Entry| (Entry.Id.as_str(), Entry))
            .collect();
        let mut Blocks = BTreeMap::new();
        assert_eq!(UnknownBlock(&Entries[1], &Blocks).unwrap(), "toggle");
        Blocks.insert("toggle".into(), NotionParent::Block("column".into()));
        assert_eq!(UnknownBlock(&Entries[1], &Blocks).unwrap(), "column");
        Blocks.insert("column".into(), NotionParent::Entry("top".into()));
        assert!(UnknownBlock(&Entries[1], &Blocks).is_none());
        for Id in ["top", "Child", "leaf"] {
            assert_eq!(Top(Id, &ById, &Blocks), "top");
        }
        assert_eq!(Top("Loop", &ById, &Blocks), "Loop");
    }
    #[test]
    fn ATitleStaysWithinOneFileName() {
        assert_eq!(FileTitle("a/b\n  ..\\c"), "a b .. c");
        assert!(FileTitle(&"星".repeat(200)).len() <= TitleBytes);
        assert_eq!(Named("top/0f Weekly 2.1.md"), ("0f", "Weekly 2.1"));
        assert_eq!(Named("top/0f.md"), ("0f", ""));
    }
}
