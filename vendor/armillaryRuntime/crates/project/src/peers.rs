//! A project conversation advertises itself while its exclusive lock is held.
//! Readers ignore records left behind by a process which has stopped.
use super::*;
use std::fs;
use std::io::{Read, Write};

pub struct Peers {
    directory: PathBuf,
    own: tempfile::TempPath,
    _lease: fs::File,
    _lockPath: tempfile::TempPath,
}
impl Peers {
    pub fn join(state: &Path, scope: &str, root: &Path) -> io::Result<Self> {
        let directory = state
            .join("projectPeers")
            .join(format!("{:x}", Sha256::digest(scope.as_bytes())));
        fs::create_dir_all(&directory)?;
        let id = uuid::Uuid::new_v4().to_string();
        let own = directory.join(format!("{id}.json"));
        let lockPath = own.with_extension("lock");
        let lease = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&lockPath)?;
        let lockPath = tempfile::TempPath::try_from_path(lockPath)?;
        lease.lock()?;
        let mut file = tempfile::NamedTempFile::new_in(&directory)?;
        let info = json!({"id":id,"process":std::process::id(),"project":root});
        file.write_all(&serde_json::to_vec(&info)?)?;
        file.persist_noclobber(&own).map_err(|e| e.error)?;
        Ok(Self {
            directory,
            own: tempfile::TempPath::try_from_path(own)?,
            _lease: lease,
            _lockPath: lockPath,
        })
    }
    pub fn list(&self) -> io::Result<Value> {
        let mut peers = Vec::new();
        for entry in fs::read_dir(&self.directory)? {
            let path = entry?.path();
            if path.as_path() == &*self.own
                || path.extension().and_then(|x| x.to_str()) != Some("json")
            {
                continue;
            }
            let file = match fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path.with_extension("lock"))
            {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            match file.try_lock() {
                Ok(()) => {
                    continue;
                }
                Err(fs::TryLockError::WouldBlock) => (),
                Err(fs::TryLockError::Error(e)) => return Err(e),
            }
            // Windows byte-range locks also exclude reads. The descriptor is
            // published separately from its liveness lock on that platform.
            let mut bytes = Vec::new();
            let descriptor = match fs::File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            descriptor.take(16385).read_to_end(&mut bytes)?;
            if bytes.len() > 16384 {
                return Err(invalid("Peer descriptor too large"));
            }
            let info: Value = serde_json::from_slice(&bytes)?;
            peers.push(info);
        }
        peers.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        Ok(json!({"peers":peers}))
    }
}
