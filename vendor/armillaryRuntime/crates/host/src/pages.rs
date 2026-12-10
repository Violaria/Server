//! Pages of a service whose search does not read them. The Host keeps a copy
//! of them as Markdown files, which a knowledge base searches as notes.
use crate::notes::blocking;
use crate::*;
use armillaryDrivers::capabilities::{NoteSource, Notion, NotionEntry, NotionParent};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::sync::RwLock;
use tokio::time::Instant;

/// How often the list of services to copy is read.
const SCAN: Duration = Duration::from_secs(5);
/// How long a copy stands before the service is asked for changes, and how
/// long after one that failed.
const REFRESH: Duration = Duration::from_secs(300);
const RETRY: Duration = Duration::from_secs(60);
/// A service tells when a page changed to the minute: one that changed later
/// than this before it was read is read once more.
const SETTLED: i64 = 120;
/// Pages copied between two records of how far a copy is.
const RECORDED: usize = 50;
/// Bytes of a title within a file name.
const TITLE: usize = 180;
/// The record of a copy, hidden from those who read notes.
const RECORD: &str = ".pages.json";

/// What a copy holds.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Record {
    /// Whether every page was copied at least once.
    whole: bool,
    pages: BTreeMap<String, Copied>,
    /// The titles of what the pages lie under at the top, by ID.
    tops: BTreeMap<String, String>,
    /// What holds each block that holds pages.
    blocks: BTreeMap<String, NotionParent>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Copied {
    path: String,
    /// When the page last changed; empty when it may have changed since.
    edited: String,
}
/// How the copy of one service stands.
struct Standing {
    key: String,
    due: Instant,
    error: Option<String>,
}
pub(crate) struct Pages {
    directory: PathBuf,
    /// By instance ID.
    standings: RwLock<BTreeMap<String, Standing>>,
}

/// The name of a copy: that of the service it is of.
fn key(instance: &BackendInstance) -> String {
    armillaryCore::stableJson::digest(&json!([instance.id, instance.endpoint]))
}
/// A title as part of a file name.
fn fileTitle(title: &str) -> String {
    let spaced: String = title
        .chars()
        .map(|character| {
            if character.is_control() || "/\\".contains(character) {
                ' '
            } else {
                character
            }
        })
        .collect();
    let mut title = spaced.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut end = title.len().min(TITLE);
    while !title.is_char_boundary(end) {
        end -= 1;
    }
    title.truncate(end);
    title
}
/// The ID and the title of a copied page, by its path.
pub(crate) fn named(path: &str) -> (&str, &str) {
    let name = path.rsplit('/').next().unwrap_or(path);
    let stem = name.strip_suffix(".md").unwrap_or(name);
    stem.split_once(' ').unwrap_or((stem, ""))
}
/// The address of a page.
pub(crate) fn address(id: &str) -> String {
    format!("https://app.notion.com/p/{id}")
}
/// The block a page or table lies in, when what holds that block is not known.
fn unknownBlock<'a>(
    entry: &'a NotionEntry,
    blocks: &'a BTreeMap<String, NotionParent>,
) -> Option<&'a String> {
    let mut parent = &entry.parent;
    for _ in 0..64 {
        match parent {
            NotionParent::Block(id) => {
                parent = match blocks.get(id) {
                    Some(parent) => parent,
                    None => return Some(id),
                }
            }
            _ => return None,
        }
    }
    None
}
/// The entry a page lies under at the top of what is shared, itself when
/// nothing shared holds it.
fn top<'a>(
    id: &'a str,
    entries: &HashMap<&'a str, &'a NotionEntry>,
    blocks: &'a BTreeMap<String, NotionParent>,
) -> &'a str {
    let mut top = id;
    for _ in 0..64 {
        let Some(entry) = entries.get(top) else { break };
        let mut parent = &entry.parent;
        for _ in 0..64 {
            let NotionParent::Block(block) = parent else {
                break;
            };
            parent = blocks.get(block).unwrap_or(&NotionParent::Top);
        }
        match parent {
            NotionParent::Entry(next) if entries.contains_key(next.as_str()) => top = next,
            _ => break,
        }
    }
    top
}
fn read(root: &Path) -> Record {
    std::fs::read(root.join(RECORD))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}
/// Writes a file that is either absent or whole.
fn place(root: &Path, path: &str, content: &[u8]) -> std::io::Result<()> {
    let target = root.join(path);
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let staged = root.join(".staged");
    std::fs::write(&staged, content)?;
    std::fs::rename(staged, target)
}
fn storage(error: impl std::fmt::Display) -> Fault {
    Fault::new("notes.unreadable", error.to_string())
}

impl Pages {
    pub fn new(dataDir: &Path) -> Self {
        Self {
            directory: dataDir.join("knowledge-pages"),
            standings: RwLock::default(),
        }
    }
    /// Where the copy of a service is kept.
    pub fn root(&self, instance: &BackendInstance) -> PathBuf {
        self.directory.join(key(instance))
    }
    /// Whether a copy can be searched, or why it cannot.
    pub fn ready(&self, instance: &BackendInstance) -> Result<bool> {
        if read(&self.root(instance)).whole {
            return Ok(true);
        }
        match self.error(&instance.id) {
            Some(code) => Err(Fault::new(
                &code,
                "The pages of this service could not be read",
            )),
            None => Ok(false),
        }
    }
    /// Why the copy of a service last failed.
    pub fn error(&self, instance: &str) -> Option<String> {
        self.standings
            .read()
            .expect("never poisoned")
            .get(instance)
            .and_then(|standing| standing.error.clone())
    }
    /// The titles of what the pages of a copy lie under.
    pub fn tops(root: &Path) -> BTreeMap<String, String> {
        read(root).tops
    }
}

impl Host {
    pub(crate) fn startPages(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        self.tasks.spawn(async move {
            let mut timer = tokio::time::interval(SCAN);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {biased; _=shutdown.cancelled()=>return, _=timer.tick()=>{}}
                let Some(host) = weak.upgrade() else { return };
                let result = tokio::select! {
                    biased;
                    _=shutdown.cancelled()=>return,
                    result=host.followPages()=>result,
                };
                if let Err(error) = result {
                    eprintln!("Knowledge pages: {}", error.code);
                }
            }
        });
    }
    /// Copies the services whose copy is due, and removes the copies of
    /// services that are gone.
    async fn followPages(&self) -> Result<()> {
        let mut newest: BTreeMap<String, BackendInstance> = BTreeMap::new();
        for body in self.store.configs("instances").await? {
            if body["driver"] != Notion::ID {
                continue;
            }
            let instance: BackendInstance = serde_json::from_value(body)
                .map_err(|_| Fault::new("config.invalid", "Stored instance is invalid"))?;
            if newest
                .get(&instance.id)
                .is_none_or(|held| held.revision < instance.revision)
            {
                newest.insert(instance.id.clone(), instance);
            }
        }
        let pages = &self.notes.pages;
        let now = Instant::now();
        let due: Vec<_> = {
            let mut standings = pages.standings.write().expect("never poisoned");
            standings.retain(|id, _| newest.contains_key(id));
            newest
                .values()
                .filter(|instance| {
                    // A change of the instance, such as its credential, is followed at once.
                    let key = format!("{}@{}", key(instance), instance.revision);
                    let standing = standings.entry(instance.id.clone()).or_insert(Standing {
                        key: String::new(),
                        due: now,
                        error: None,
                    });
                    if standing.key != key {
                        standing.key = key;
                        standing.due = now;
                    }
                    standing.due <= now
                })
                .collect()
        };
        let wanted: BTreeSet<String> = newest.values().map(key).collect();
        let directory = pages.directory.clone();
        blocking(move || -> std::io::Result<()> {
            let Ok(entries) = std::fs::read_dir(directory) else {
                return Ok(());
            };
            for entry in entries {
                let entry = entry?;
                if !wanted.contains(entry.file_name().to_string_lossy().as_ref()) {
                    std::fs::remove_dir_all(entry.path())?;
                }
            }
            Ok(())
        })
        .await?
        .map_err(storage)?;
        for instance in due {
            let result = self.copyPages(instance).await;
            let mut standings = pages.standings.write().expect("never poisoned");
            if let Some(standing) = standings.get_mut(&instance.id) {
                standing.due = Instant::now() + if result.is_ok() { REFRESH } else { RETRY };
                standing.error = result.err().map(|error| error.code);
            }
        }
        Ok(())
    }
    /// Brings the copy of one service in step with it.
    async fn copyPages(&self, instance: &BackendInstance) -> Result<()> {
        let notion = Notion {
            transport: self.driver.transport.clone(),
        };
        let root = self.notes.pages.root(instance);
        let (entries, complete) = notion.list(instance).await?;
        let mut record = {
            let root = root.clone();
            blocking(move || std::fs::create_dir_all(&root).map(|()| read(&root)))
                .await?
                .map_err(storage)?
        };
        for entry in &entries {
            while let Some(block) = unknownBlock(entry, &record.blocks).cloned() {
                let parent = notion.block(instance, &block).await?;
                record.blocks.insert(block, parent);
            }
        }
        let byId: HashMap<&str, &NotionEntry> = entries
            .iter()
            .map(|entry| (entry.id.as_str(), entry))
            .collect();
        let blocks = record.blocks.clone();
        let mut tops = BTreeMap::new();
        let mut written = 0;
        for entry in entries.iter().filter(|entry| entry.page) {
            let top = top(&entry.id, &byId, &blocks);
            let title = fileTitle(&entry.title);
            let path = format!("{top}/{} {title}", entry.id);
            let path = format!("{}.md", path.trim_end());
            tops.insert(
                top.to_owned(),
                byId.get(top).map_or(String::new(), |top| top.title.clone()),
            );
            let prior = record.pages.get(&entry.id).cloned();
            let held = prior.as_ref().is_some_and(|prior| {
                prior.path == path && !entry.edited.is_empty() && prior.edited == entry.edited
            });
            if held
                && tokio::fs::try_exists(root.join(&path))
                    .await
                    .unwrap_or(false)
            {
                continue;
            }
            let Some(text) = notion.read(instance, entry).await? else {
                continue;
            };
            let (folder, name) = (root.clone(), path.clone());
            blocking(move || {
                place(&folder, &name, text.as_bytes())?;
                match prior {
                    Some(prior) if prior.path != name => removed(&folder, &prior.path),
                    _ => Ok(()),
                }
            })
            .await?
            .map_err(storage)?;
            let settled = chrono::DateTime::parse_from_rfc3339(&entry.edited)
                .is_ok_and(|edited| chrono::Utc::now().timestamp() - edited.timestamp() > SETTLED);
            record.pages.insert(
                entry.id.clone(),
                Copied {
                    path,
                    edited: if settled {
                        entry.edited.clone()
                    } else {
                        String::new()
                    },
                },
            );
            written += 1;
            if written % RECORDED == 0 {
                self.recordPages(&root, &record).await?;
            }
        }
        if complete {
            // What is no longer shared leaves the copy.
            let gone: Vec<_> = record
                .pages
                .extract_if(.., |id, _| {
                    byId.get(id.as_str()).is_none_or(|entry| !entry.page)
                })
                .map(|(_, copied)| copied.path)
                .collect();
            let folder = root.clone();
            blocking(move || gone.iter().try_for_each(|path| removed(&folder, path)))
                .await?
                .map_err(storage)?;
        }
        record.tops = tops;
        record.whole = true;
        self.recordPages(&root, &record).await
    }
    async fn recordPages(&self, root: &Path, record: &Record) -> Result<()> {
        let root = root.to_owned();
        let bytes = serde_json::to_vec(record).map_err(storage)?;
        blocking(move || place(&root, RECORD, &bytes))
            .await?
            .map_err(storage)
    }
}
fn removed(root: &Path, path: &str) -> std::io::Result<()> {
    match std::fs::remove_file(root.join(path)) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, parent: NotionParent) -> NotionEntry {
        NotionEntry {
            id: id.into(),
            title: id.into(),
            edited: String::new(),
            parent,
            page: true,
            row: false,
        }
    }
    #[test]
    fn aPageLiesUnderTheTopmostEntryThatHoldsIt() {
        let entries = [
            entry("top", NotionParent::Entry("unshared".into())),
            entry("child", NotionParent::Block("toggle".into())),
            entry("leaf", NotionParent::Entry("child".into())),
            entry("loop", NotionParent::Entry("loop".into())),
        ];
        let byId: HashMap<_, _> = entries
            .iter()
            .map(|entry| (entry.id.as_str(), entry))
            .collect();
        let mut blocks = BTreeMap::new();
        assert_eq!(unknownBlock(&entries[1], &blocks).unwrap(), "toggle");
        blocks.insert("toggle".into(), NotionParent::Block("column".into()));
        assert_eq!(unknownBlock(&entries[1], &blocks).unwrap(), "column");
        blocks.insert("column".into(), NotionParent::Entry("top".into()));
        assert!(unknownBlock(&entries[1], &blocks).is_none());
        for id in ["top", "child", "leaf"] {
            assert_eq!(top(id, &byId, &blocks), "top");
        }
        assert_eq!(top("loop", &byId, &blocks), "loop");
    }
    #[test]
    fn aTitleStaysWithinOneFileName() {
        assert_eq!(fileTitle("a/b\n  ..\\c"), "a b .. c");
        assert!(fileTitle(&"星".repeat(200)).len() <= TITLE);
        assert_eq!(named("top/0f Weekly 2.1.md"), ("0f", "Weekly 2.1"));
        assert_eq!(named("top/0f.md"), ("0f", ""));
    }
}
