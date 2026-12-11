//! What became of the changes this computer was asked for. A change that is
//! asked for again is not made again.
use super::{ComputerReply, Fault, Reply};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
    path::PathBuf,
};

pub struct Ledger {
    Directory: PathBuf,
}
/// What the ledger knows of a call.
pub enum Entry {
    /// The call is new and is now recorded as begun.
    Begun,
    /// The call was answered this way, or began and has no known outcome.
    Known(Box<ComputerReply>),
}
impl Ledger {
    pub fn Open(State: &std::path::Path) -> io::Result<Self> {
        let Directory = State.join("folderCalls");
        fs::create_dir_all(&Directory)?;
        // A delayed Host retry still names the original call, even after weeks offline.
        #[cfg(unix)]
        fs::File::open(State)?.sync_all()?;
        Ok(Self { Directory })
    }
    fn Path(&self, Id: &str) -> PathBuf {
        self.Directory
            .join(format!("{}.json", super::Digest(Id.as_bytes())))
    }
    pub fn Begin(&self, Id: &str) -> io::Result<Entry> {
        let Path = self.Path(Id);
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&Path)
        {
            Ok(mut File) => {
                File.write_all(b"{}")?;
                File.sync_all()?;
                #[cfg(unix)]
                fs::File::open(&self.Directory)?.sync_all()?;
                Ok(Entry::Begun)
            }
            Err(Error) if Error.kind() == io::ErrorKind::AlreadyExists => {
                // A process may have died after creating the claim but before writing it.
                let Record: Value = match serde_json::from_slice(&fs::read(&Path)?) {
                    Ok(Record) => Record,
                    Err(Error) if Error.is_eof() => Value::Null,
                    Err(Error) => return Err(Error.into()),
                };
                let Known = match Record.get("Reply") {
                    Some(Value) => serde_json::from_value(Value.clone())?,
                    None => {
                        let mut Unknown = Fault(
                            "Tool.EffectUnknown",
                            "The call began on this computer and its outcome is not known",
                        );
                        Unknown.Unknown = Some(true);
                        Reply(Err(Unknown))
                    }
                };
                Ok(Entry::Known(Box::new(Known)))
            }
            Err(Error) => Err(Error),
        }
    }
    pub fn Finish(&self, Id: &str, Reply: &ComputerReply) -> io::Result<()> {
        crate::Receipt::Replace(
            &self.Path(Id),
            &serde_json::to_vec(&json!({ "Reply": Reply }))?,
        )
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn HistoricalClaimsSurviveAWeekOfflineAndTornClaimsStayUnknown() {
        let State = tempfile::tempdir().unwrap();
        let First = Ledger::Open(State.path()).unwrap();
        let Earlier = std::time::SystemTime::now() - std::time::Duration::from_secs(10 * 86400);
        let Answer = Reply(Err(Fault("File.Conflict", "Changed before writing")));
        for (Id, Body) in [
            ("Finished", json!({"Reply": Answer}).to_string()),
            ("Started", "{}".into()),
            ("Torn", "{".into()),
        ] {
            let FileName = First.Path(Id);
            fs::write(&FileName, Body).unwrap();
            fs::File::options()
                .write(true)
                .open(FileName)
                .unwrap()
                .set_modified(Earlier)
                .unwrap();
        }
        let Second = Ledger::Open(State.path()).unwrap();
        for Id in ["Started", "Torn", "Finished"] {
            let Entry::Known(Stored) = Second.Begin(Id).unwrap() else {
                panic!("Repeated {Id}");
            };
            if Id == "Finished" {
                assert_eq!(*Stored, Answer);
            } else {
                assert_eq!(Stored.Fault.unwrap().Unknown, Some(true));
            }
        }
        assert!(matches!(First.Begin("New").unwrap(), Entry::Begun));
        assert!(matches!(Second.Begin("New").unwrap(), Entry::Known(_)));
        First.Finish("New", &Answer).unwrap();
        assert!(matches!(Second.Begin("New").unwrap(), Entry::Known(Stored) if *Stored == Answer));
    }
}
