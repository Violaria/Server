//! What file changes replaced, so that the person can take them back.
use super::{Folder, digest, place};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

/// Changes kept of a folder.
const KEPT: usize = 512;

/// One file change of a tool call.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Change {
    callId: String,
    path: String,
    before: Option<String>,
    after: String,
}

/// The changes of one folder, each in a file named by its time.
pub(super) struct History {
    directory: PathBuf,
}
impl History {
    pub(super) fn of(state: &Path, folder: &Path) -> Self {
        let name = digest(folder.as_os_str().as_encoded_bytes());
        Self {
            directory: state.join("changes").join(&name[..32]),
        }
    }
    /// The records, oldest first.
    fn records(&self) -> io::Result<Vec<PathBuf>> {
        let mut found = match std::fs::read_dir(&self.directory) {
            Ok(entries) => entries
                .map(|entry| Ok(entry?.path()))
                .collect::<io::Result<Vec<_>>>()?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error),
        };
        found.sort();
        Ok(found)
    }
    /// Keeps a change that is about to be made and gives where it is kept.
    pub(super) fn keep(
        &self,
        call: &str,
        path: &str,
        before: Option<&str>,
        after: &str,
    ) -> io::Result<PathBuf> {
        let mut options = std::fs::DirBuilder::new();
        options.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut options, 0o700);
        options.create(&self.directory)?;
        let records = self.records()?;
        for old in records
            .iter()
            .take((records.len() + 1).saturating_sub(KEPT))
        {
            std::fs::remove_file(old)?;
        }
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos();
        let place = self
            .directory
            .join(format!("{time:032}-{}.json", uuid::Uuid::new_v4()));
        let change = Change {
            callId: call.into(),
            path: path.into(),
            before: before.map(Into::into),
            after: after.into(),
        };
        std::fs::write(&place, serde_json::to_vec(&change)?)?;
        Ok(place)
    }
}

impl Folder {
    /// Restores every file the calls changed to what it was before them, and gives
    /// the paths. Nothing is restored when one was changed by something else since.
    pub fn rewind(&self, state: &Path, calls: &[String]) -> io::Result<Vec<String>> {
        let history = History::of(state, &self.root);
        let mut records = Vec::new();
        let mut first = BTreeMap::new();
        let mut last = BTreeMap::new();
        for record in history.records()? {
            let change: Change = serde_json::from_slice(&std::fs::read(&record)?)?;
            if !calls.contains(&change.callId) {
                continue;
            }
            first.entry(change.path.clone()).or_insert(change.before);
            last.insert(change.path, change.after);
            records.push(record);
        }
        let failed = |fault: ArmillaryProtocol::ComputerFault| io::Error::other(fault.message);
        for (path, after) in &last {
            if self.text(path).map_err(failed)?.as_ref() != Some(after) {
                return Err(io::Error::other(format!(
                    "{path} has changed since the conversation wrote it"
                )));
            }
        }
        for (path, before) in &first {
            let inside = place(path).map_err(failed)?;
            match before {
                Some(text) => self.store(&inside, true, text).map_err(failed)?,
                None => self.directory.remove_file(&inside)?,
            }
        }
        for record in records {
            std::fs::remove_file(record)?;
        }
        Ok(first.into_keys().collect())
    }
}
