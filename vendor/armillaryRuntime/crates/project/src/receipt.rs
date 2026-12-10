//! Record the local decision and effect against the remote model call ID.
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub(crate) fn replace(path: &Path, data: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| super::invalid("Receipt directory missing"))?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    file.write_all(data)?;
    file.as_file().sync_all()?;
    file.persist(path).map_err(|e| e.error)?;
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}

pub(super) struct Receipt {
    directory: PathBuf,
    record: Value,
}

impl Receipt {
    pub(super) fn begin(
        home: &Path,
        scope: &str,
        modelCall: &str,
        tool: &armillaryProtocol::ToolCall,
        project: &Path,
        preview: &Value,
        decision: super::Decision,
    ) -> io::Result<Self> {
        let identity = serde_json::to_vec(&(scope, modelCall, &tool.id))?;
        let id = format!("{:x}", Sha256::digest(identity));
        let ledger = home.join("projectEffects");
        fs::create_dir_all(&ledger)?;
        let directory = ledger.join(id);
        // This is the cross-process claim. A crash here leaves a claim which cannot be replayed.
        fs::create_dir(&directory)?;
        #[cfg(unix)]
        fs::File::open(&ledger)?.sync_all()?;
        let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(preview)?));
        let record = json!({"modelCall":modelCall,"toolCall":tool.id,"tool":tool.name,
                            "project":project,"previewDigest":digest,"decision":decision.name(),
                            "status":if decision == super::Decision::Denied { "denied" } else { "started" }});
        replace(
            &directory.join("receipt.json"),
            &serde_json::to_vec(&record)?,
        )?;
        Ok(Self { directory, record })
    }

    pub(super) fn finish(mut self, outcome: &io::Result<Value>) -> io::Result<()> {
        self.record["status"] = json!(if outcome.is_ok() {
            "completed"
        } else {
            "failed"
        });
        if let Ok(value) = outcome {
            self.record["resultDigest"] =
                json!(format!("{:x}", Sha256::digest(serde_json::to_vec(value)?)));
        }
        replace(
            &self.directory.join("receipt.json"),
            &serde_json::to_vec(&self.record)?,
        )
    }
}
