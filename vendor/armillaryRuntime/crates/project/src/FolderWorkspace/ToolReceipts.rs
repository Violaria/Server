//! What became of the changes this computer was asked for. A change that is
//! asked for again is not made again.
use super::{ComputerReply, fault, reply};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
    path::PathBuf,
};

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
        // A delayed Host retry still names the original call, even after weeks offline.
        #[cfg(unix)]
        fs::File::open(state)?.sync_all()?;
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
                #[cfg(unix)]
                fs::File::open(&self.directory)?.sync_all()?;
                Ok(Entry::Begun)
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                // A process may have died after creating the claim but before writing it.
                let record: Value = match serde_json::from_slice(&fs::read(&path)?) {
                    Ok(Record) => Record,
                    Err(Error) if Error.is_eof() => Value::Null,
                    Err(Error) => return Err(Error.into()),
                };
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
        crate::Receipt::replace(
            &self.path(id),
            &serde_json::to_vec(&json!({ "reply": reply }))?,
        )
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn HistoricalClaimsSurviveAWeekOfflineAndTornClaimsStayUnknown() {
        let State = tempfile::tempdir().unwrap();
        let First = Ledger::open(State.path()).unwrap();
        let Earlier = std::time::SystemTime::now() - std::time::Duration::from_secs(10 * 86400);
        let Answer = reply(Err(fault("file.conflict", "Changed before writing")));
        for (Id, Body) in [
            ("Finished", json!({"reply": Answer}).to_string()),
            ("Started", "{}".into()),
            ("Torn", "{".into()),
        ] {
            let FileName = First.path(Id);
            fs::write(&FileName, Body).unwrap();
            fs::File::options()
                .write(true)
                .open(FileName)
                .unwrap()
                .set_modified(Earlier)
                .unwrap();
        }
        let Second = Ledger::open(State.path()).unwrap();
        for Id in ["Started", "Torn", "Finished"] {
            let Entry::Known(Stored) = Second.begin(Id).unwrap() else {
                panic!("Repeated {Id}");
            };
            if Id == "Finished" {
                assert_eq!(*Stored, Answer);
            } else {
                assert_eq!(Stored.fault.unwrap().unknown, Some(true));
            }
        }
        assert!(matches!(First.begin("New").unwrap(), Entry::Begun));
        assert!(matches!(Second.begin("New").unwrap(), Entry::Known(_)));
        First.finish("New", &Answer).unwrap();
        assert!(matches!(Second.begin("New").unwrap(), Entry::Known(Stored) if *Stored == Answer));
    }
}
