//! What became of the changes this computer was asked for. A change that is
//! asked for again is not made again.
use super::{ComputerReply, fault, reply};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
    path::PathBuf,
    time::{Duration, SystemTime},
};

/// How long an outcome is kept.
const KEPT: Duration = Duration::from_secs(7 * 24 * 60 * 60);

pub struct Ledger {
    directory: PathBuf,
}
/// What the ledger knows of a call.
pub enum Entry {
    /// The call is new and is now recorded as begun.
    Begun,
    /// The call was answered this way, or began and has no known outcome.
    Known(Box<ComputerReply>),
}
impl Ledger {
    pub fn open(state: &std::path::Path) -> io::Result<Self> {
        let directory = state.join("folderCalls");
        fs::create_dir_all(&directory)?;
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let old = entry
                .metadata()?
                .modified()?
                .checked_add(KEPT)
                .is_some_and(|end| end < SystemTime::now());
            if old {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(Self { directory })
    }
    fn path(&self, id: &str) -> PathBuf {
        self.directory
            .join(format!("{}.json", super::digest(id.as_bytes())))
    }
    pub fn begin(&self, id: &str) -> io::Result<Entry> {
        let path = self.path(id);
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut file) => {
                file.write_all(b"{}")?;
                file.sync_all()?;
                Ok(Entry::Begun)
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let record: Value = serde_json::from_slice(&fs::read(&path)?)?;
                let known = match record.get("reply") {
                    Some(value) => serde_json::from_value(value.clone())?,
                    None => {
                        let mut unknown = fault(
                            "tool.effectUnknown",
                            "The call began on this computer and its outcome is not known",
                        );
                        unknown.unknown = Some(true);
                        reply(Err(unknown))
                    }
                };
                Ok(Entry::Known(Box::new(known)))
            }
            Err(error) => Err(error),
        }
    }
    pub fn finish(&self, id: &str, reply: &ComputerReply) -> io::Result<()> {
        crate::receipt::replace(
            &self.path(id),
            &serde_json::to_vec(&json!({ "reply": reply }))?,
        )
    }
}
