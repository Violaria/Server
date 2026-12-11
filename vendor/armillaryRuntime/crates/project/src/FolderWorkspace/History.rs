//! What file changes replaced, so that the person can take them back.
use super::{Digest, Folder, Place};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

/// Changes kept of a folder.
const Kept: usize = 512;

/// One file change of a tool call.
#[derive(Serialize, Deserialize)]
struct Change {
    CallId: String,
    Path: String,
    Before: Option<String>,
    After: String,
}

/// The changes of one folder, each in a file named by its time.
pub(super) struct History {
    Directory: PathBuf,
}
impl History {
    pub(super) fn Of(State: &Path, Folder: &Path) -> Self {
        let Name = Digest(Folder.as_os_str().as_encoded_bytes());
        Self {
            Directory: State.join("changes").join(&Name[..32]),
        }
    }
    /// The records, oldest first.
    fn Records(&self) -> io::Result<Vec<PathBuf>> {
        let mut Found = match std::fs::read_dir(&self.Directory) {
            Ok(Entries) => Entries
                .map(|Entry| Ok(Entry?.path()))
                .collect::<io::Result<Vec<_>>>()?,
            Err(Error) if Error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(Error) => return Err(Error),
        };
        Found.sort();
        Ok(Found)
    }
    /// Keeps a change that is about to be made and gives where it is kept.
    pub(super) fn Keep(
        &self,
        Call: &str,
        Path: &str,
        Before: Option<&str>,
        After: &str,
    ) -> io::Result<PathBuf> {
        let mut Options = std::fs::DirBuilder::new();
        Options.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut Options, 0o700);
        Options.create(&self.Directory)?;
        let Records = self.Records()?;
        for Old in Records
            .iter()
            .take((Records.len() + 1).saturating_sub(Kept))
        {
            std::fs::remove_file(Old)?;
        }
        let Time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos();
        let Place = self
            .Directory
            .join(format!("{Time:032}-{}.json", uuid::Uuid::new_v4()));
        let Change = Change {
            CallId: Call.into(),
            Path: Path.into(),
            Before: Before.map(Into::into),
            After: After.into(),
        };
        std::fs::write(&Place, serde_json::to_vec(&Change)?)?;
        Ok(Place)
    }
}

impl Folder {
    /// Restores every file the calls changed to what it was before them, and gives
    /// the paths. Nothing is restored when one was changed by something else since.
    pub fn Rewind(&self, State: &Path, Calls: &[String]) -> io::Result<Vec<String>> {
        let History = History::Of(State, &self.Root);
        let mut Records = Vec::new();
        let mut First = BTreeMap::new();
        let mut Last = BTreeMap::new();
        for Record in History.Records()? {
            let Change: Change = serde_json::from_slice(&std::fs::read(&Record)?)?;
            if !Calls.contains(&Change.CallId) {
                continue;
            }
            First.entry(Change.Path.clone()).or_insert(Change.Before);
            Last.insert(Change.Path, Change.After);
            Records.push(Record);
        }
        let Failed = |Fault: ArmillaryProtocol::ComputerFault| io::Error::other(Fault.Message);
        for (Path, After) in &Last {
            if self.Text(Path).map_err(Failed)?.as_ref() != Some(After) {
                return Err(io::Error::other(format!(
                    "{Path} has changed since the conversation wrote it"
                )));
            }
        }
        for (Path, Before) in &First {
            let Inside = Place(Path).map_err(Failed)?;
            match Before {
                Some(Text) => self.Store(&Inside, true, Text).map_err(Failed)?,
                None => self.Directory.remove_file(&Inside)?,
            }
        }
        for Record in Records {
            std::fs::remove_file(Record)?;
        }
        Ok(First.into_keys().collect())
    }
}
