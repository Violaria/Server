//! Record the local decision and effect against the remote model call ID.
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub(crate) fn Replace(Path: &Path, Data: &[u8]) -> io::Result<()> {
    let Parent = Path
        .parent()
        .ok_or_else(|| super::Invalid("Receipt directory missing"))?;
    let mut File = tempfile::NamedTempFile::new_in(Parent)?;
    File.write_all(Data)?;
    File.as_file().sync_all()?;
    File.persist(Path).map_err(|E| E.error)?;
    #[cfg(unix)]
    fs::File::open(Parent)?.sync_all()?;
    Ok(())
}

pub(super) struct Receipt {
    Directory: PathBuf,
    Record: Value,
}

impl Receipt {
    pub(super) fn Begin(
        Home: &Path,
        Scope: &str,
        ModelCall: &str,
        Tool: &ArmillaryProtocol::ToolCall,
        Project: &Path,
        Preview: &Value,
        Decision: super::Decision,
    ) -> io::Result<Self> {
        let Identity = serde_json::to_vec(&(Scope, ModelCall, &Tool.Id))?;
        let Id = format!("{:x}", Sha256::digest(Identity));
        let Ledger = Home.join("projectEffects");
        fs::create_dir_all(&Ledger)?;
        let Directory = Ledger.join(Id);
        // This is the cross-process claim. A crash here leaves a claim which cannot be replayed.
        fs::create_dir(&Directory)?;
        #[cfg(unix)]
        fs::File::open(&Ledger)?.sync_all()?;
        let Digest = format!("{:x}", Sha256::digest(serde_json::to_vec(Preview)?));
        let Record = json!({"ModelCall":ModelCall,"ToolCall":Tool.Id,"Tool":Tool.Name,
                            "Project":Project,"PreviewDigest":Digest,"Decision":Decision.Name(),
                            "Status":if Decision == super::Decision::Denied { "Denied" } else { "Started" }});
        Replace(
            &Directory.join("receipt.json"),
            &serde_json::to_vec(&Record)?,
        )?;
        Ok(Self { Directory, Record })
    }

    pub(super) fn Finish(mut self, Outcome: &io::Result<Value>) -> io::Result<()> {
        self.Record["Status"] = json!(if Outcome.is_ok() {
            "Completed"
        } else {
            "Failed"
        });
        if let Ok(Value) = Outcome {
            self.Record["ResultDigest"] =
                json!(format!("{:x}", Sha256::digest(serde_json::to_vec(Value)?)));
        }
        Replace(
            &self.Directory.join("receipt.json"),
            &serde_json::to_vec(&self.Record)?,
        )
    }
}
