//! The two signing keys rotate as a unit. Startup never creates a missing identity.
use super::{Invalid, Result};
use ArmillaryProtocol::{
    DeviceEndpointTrust, DeviceHello, DeviceHelloProof, DeviceHost, LimitDeviceBindingBytes,
};
use aws_lc_rs::{
    rand::{SecureRandom, SystemRandom},
    signature::{Ed25519KeyPair, KeyPair, ML_DSA_65_SIGNING, PqdsaKeyPair},
};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
};
use zeroize::Zeroizing;

pub(super) fn PrivateBytes(Path: &Path, Limit: usize) -> Result<Zeroizing<Vec<u8>>> {
    let mut Options = OpenOptions::new();
    Options.read(true);
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        Options.custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
    }
    let File = Options.open(Path).map_err(|_| Invalid())?;
    let Meta = File.metadata().map_err(|_| Invalid())?;
    if !Meta.is_file() || Meta.len() > Limit as u64 {
        return Err(Invalid());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if Meta.mode() & 0o077 != 0 || Meta.nlink() != 1 {
            return Err(Invalid());
        }
    }
    let mut Bytes = Zeroizing::new(Vec::with_capacity(Limit + 1));
    File.take(Limit as u64 + 1)
        .read_to_end(&mut Bytes)
        .map_err(|_| Invalid())?;
    if Bytes.len() > Limit {
        return Err(Invalid());
    }
    Ok(Bytes)
}

pub struct Identity {
    Ed: Ed25519KeyPair,
    Pq: PqdsaKeyPair,
}

// Two independent 32-byte seeds, followed by a checksum of the derived public keys.
const Prefix: &[u8] = b"Armillary.DeviceIdentity.V1\n";
const Size: usize = Prefix.len() + 64 + 32;

impl Identity {
    fn FromSeeds(Seeds: &[u8]) -> Result<Self> {
        let Ed = Ed25519KeyPair::from_seed_unchecked(&Seeds[..32]).map_err(|_| Invalid())?;
        let Pq =
            PqdsaKeyPair::from_seed(&ML_DSA_65_SIGNING, &Seeds[32..]).map_err(|_| Invalid())?;
        Ok(Self { Ed, Pq })
    }
    fn Checksum(&self) -> [u8; 32] {
        Sha256::new()
            .chain_update(self.Ed.public_key().as_ref())
            .chain_update(self.Pq.public_key().as_ref())
            .finalize()
            .into()
    }
    pub fn Load(Path: &Path) -> Result<Self> {
        let Bytes = PrivateBytes(Path, Size)?;
        if Bytes.len() != Size || !Bytes.starts_with(Prefix) {
            return Err(Invalid());
        }
        let Identity = Self::FromSeeds(&Bytes[Prefix.len()..Size - 32])?;
        if Identity.Checksum() != Bytes[Size - 32..] {
            return Err(Invalid());
        }
        Ok(Identity)
    }
    /// Provision offline, in a private directory. A rotation requires the
    /// existing valid identity and replaces the pair with one atomic rename.
    pub fn Create(Path: &Path) -> Result<Self> {
        Self::Write(Path, false)
    }
    pub fn Rotate(Path: &Path) -> Result<Self> {
        Self::Write(Path, true)
    }
    fn Write(Path: &Path, Rotate: bool) -> Result<Self> {
        let Parent = Path
            .parent()
            .filter(|P| !P.as_os_str().is_empty())
            .ok_or_else(Invalid)?;
        #[cfg(unix)]
        let Directory = {
            use std::os::unix::fs::MetadataExt;
            let Dir = File::open(Parent).map_err(|_| Invalid())?;
            if Dir.metadata().map_err(|_| Invalid())?.mode() & 0o022 != 0 {
                return Err(Invalid());
            }
            Dir.try_lock().map_err(|_| Invalid())?;
            Dir
        };
        if Rotate {
            Self::Load(Path)?;
        }
        let mut Seeds = Zeroizing::new([0u8; 64]);
        SystemRandom::new()
            .fill(Seeds.as_mut())
            .map_err(|_| Invalid())?;
        let Keys = Self::FromSeeds(Seeds.as_ref())?;
        let mut Tmp = tempfile::NamedTempFile::new_in(Parent).map_err(|_| Invalid())?;
        Tmp.write_all(Prefix)
            .and_then(|_| Tmp.write_all(Seeds.as_ref()))
            .and_then(|_| Tmp.write_all(&Keys.Checksum()))
            .and_then(|_| Tmp.as_file().sync_all())
            .map_err(|_| Invalid())?;
        if Rotate {
            Tmp.persist(Path)
        } else {
            Tmp.persist_noclobber(Path)
        }
        .map_err(|_| Invalid())?;
        #[cfg(unix)]
        Directory.sync_all().map_err(|_| Invalid())?;
        Ok(Keys)
    }
    pub(super) fn Trust(&self, HostId: String, SpkiSha256: Option<String>) -> DeviceEndpointTrust {
        DeviceEndpointTrust {
            HostId,
            Ed25519: hex::encode(self.Ed.public_key().as_ref()),
            MlDsa65: hex::encode(self.Pq.public_key().as_ref()),
            SpkiSha256,
        }
    }
    pub(super) fn Prove(
        &self,
        Hello: &DeviceHello,
        Host: DeviceHost,
        Binding: &[u8; LimitDeviceBindingBytes as usize],
    ) -> Result<DeviceHelloProof> {
        let Input = Zeroizing::new(Hello.SigningInput(&Host, Binding).map_err(|_| Invalid())?);
        let Ed = self.Ed.try_sign(&Input).map_err(|_| Invalid())?;
        let mut Pq = vec![0; ML_DSA_65_SIGNING.signature_len()];
        let Written = self.Pq.sign(&Input, &mut Pq).map_err(|_| Invalid())?;
        if Written != Pq.len() {
            return Err(Invalid());
        }
        Ok(DeviceHelloProof {
            Host,
            Ed25519: hex::encode(Ed.as_ref()),
            MlDsa65: hex::encode(Pq),
        })
    }
}
