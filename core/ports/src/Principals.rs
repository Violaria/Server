//! Host credentials and their authority.
use crate::{Fault, Result};
pub use ArmillaryKernel::Authority::*;
use ArmillaryProtocol::PrincipalAccess;

/// The authority a request runs with.
#[derive(Clone, Debug, PartialEq)]
pub enum Caller {
    /// The local service owner; HTTP requests cannot claim it.
    LocalOwner,
    Principal {
        Id: String,
        KeyId: Option<String>,
        Access: Box<PrincipalAccess>,
    },
}

/// Reserved identity for owner operations inside Armillarium.
pub const LocalOwner: &str = "LocalOwner";

/// The workspace ID of a folder starts with this.
pub const FolderPrefix: &str = "folder-";
/// Whether a workspace is a folder of a device. Memory that a Recipe binds
/// is open to a folder; the Host checks that its principal may reach it.
pub fn IsFolder(Workspace: &str) -> bool {
    Workspace
        .strip_prefix(FolderPrefix)
        .is_some_and(|Rest| Rest.len() == 32 && Rest.bytes().all(|Byte| Byte.is_ascii_hexdigit()))
}

impl Caller {
    pub fn Actor(&self) -> ArmillaryProtocol::ExecutionActor {
        use ArmillaryProtocol::{ExecutionActor, LocalOwnerActor, OperatorActor};
        match self {
            Self::LocalOwner => ExecutionActor::LocalOwner(LocalOwnerActor {
                Kind: "LocalOwner".into(),
            }),
            Self::Principal { Id, KeyId, .. } => ExecutionActor::Operator(OperatorActor {
                Kind: "Operator".into(),
                PrincipalId: Id.clone(),
                KeyId: KeyId.clone(),
            }),
        }
    }

    pub fn Access(&self) -> Option<&PrincipalAccess> {
        match self {
            Self::LocalOwner => None,
            Self::Principal { Access, .. } => Some(Access),
        }
    }

    /// The name the caller's work is recorded under.
    pub fn Owner(&self) -> &str {
        match self {
            Caller::LocalOwner => LocalOwner,
            Caller::Principal { Id, .. } => Id,
        }
    }
    /// Whether the caller holds a scope.
    pub fn HasScope(&self, Scope: &ArmillaryProtocol::Scope) -> bool {
        match self {
            Caller::LocalOwner => true,
            Caller::Principal { Access, .. } => Access.Scopes.contains(Scope),
        }
    }
    pub fn PrincipalId(&self) -> Option<&str> {
        match self {
            Caller::LocalOwner => None,
            Caller::Principal { Id, .. } => Some(Id),
        }
    }
    pub fn RequireScope(&self, Scope: &ArmillaryProtocol::Scope) -> Result<()> {
        if self.HasScope(Scope) {
            Ok(())
        } else {
            Err(
                Fault::New("Auth.ScopeMissing", "The caller lacks the required scope")
                    .Param("Scope", serde_json::json!(Scope)),
            )
        }
    }
    /// Whether the caller may use resource `id` of a category.
    pub fn Allows(&self, Resource: Resource, Id: &str) -> bool {
        match self {
            Caller::LocalOwner => true,
            Caller::Principal { Access, .. } => Grants(Grant(&Access.Grants, Resource), Id),
        }
    }
    /// Admits a resource the caller may use; any other reads as absent.
    pub fn Require(
        &self,
        Resource: Resource,
        Id: &str,
        Absent: impl FnOnce() -> Fault,
    ) -> Result<()> {
        if self.Allows(Resource, Id) {
            Ok(())
        } else {
            Err(Absent())
        }
    }
    /// Admits access the caller may hand to another principal or key.
    pub fn Delegate(&self, Access: &PrincipalAccess) -> Result<()> {
        match self {
            Caller::LocalOwner => Ok(()),
            Caller::Principal { Access: Own, .. } if Within(Access, Own) => Ok(()),
            Caller::Principal { .. } => Err(Fault::New(
                "Auth.DelegationExceeded",
                "Issued access exceeds the issuer's own access",
            )),
        }
    }
}

const KeyPrefix: &str = "arm_sk_";

fn Hex(Bytes: &[u8]) -> String {
    Bytes.iter().map(|Byte| format!("{Byte:02x}")).collect()
}

/// A new key: its public ID, the complete key shown once, and the verifier
/// the Store keeps.
pub struct IssuedKey {
    pub KeyId: String,
    pub Secret: String,
    pub Verifier: String,
}

/// Generates a key from the system's secure random source.
pub fn IssueKey() -> Result<IssuedKey> {
    Issue(KeyPrefix, Verifier)
}

fn Issue(Prefix: &str, Derive: fn(&str, &str) -> String) -> Result<IssuedKey> {
    WithId(Prefix, RandomHex::<8>()?, Derive)
}

fn RandomHex<const N: usize>() -> Result<String> {
    use ring::rand::{SecureRandom, SystemRandom};
    let mut Bytes = [0u8; N];
    SystemRandom::new()
        .fill(&mut Bytes)
        .map_err(|_| Fault::New("Auth.Random", "Secure random source is unavailable"))?;
    Ok(Hex(&Bytes))
}

pub fn ReserveKeyId() -> Result<String> {
    RandomHex::<8>()
}

pub fn GuestKey(Boot: &crate::Sandboxes::Boot) -> Result<IssuedKey> {
    let Id = &Boot.Identity().KeyId;
    if Id.len() != 16 || !Id.bytes().all(|B| matches!(B,b'0'..=b'9'|b'a'..=b'f')) {
        return Err(InvalidPairing());
    }
    WithId(KeyPrefix, Id.clone(), Verifier)
}

fn WithId(Prefix: &str, KeyId: String, Derive: fn(&str, &str) -> String) -> Result<IssuedKey> {
    let Secret = RandomHex::<32>()?;
    Ok(IssuedKey {
        Verifier: Derive(&KeyId, &Secret),
        Secret: format!("{Prefix}{KeyId}_{Secret}"),
        KeyId,
    })
}

/// The key ID and secret of a key's text, or nothing for another format.
pub fn ParseKey(Text: &str) -> Option<(&str, &str)> {
    let (KeyId, Secret) = Text.strip_prefix(KeyPrefix)?.split_once('_')?;
    let Valid = |Part: &str, Length: std::ops::RangeInclusive<usize>| {
        Length.contains(&Part.len())
            && Part
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || Byte == b'_' || Byte == b'-')
    };
    (Valid(KeyId, 12..=32)
        && KeyId.bytes().all(|Byte| Byte.is_ascii_alphanumeric())
        && Valid(Secret, 43..=128))
    .then_some((KeyId, Secret))
}

/// The domain-separated digest the Store keeps instead of a secret.
pub fn Verifier(KeyId: &str, Secret: &str) -> String {
    crate::Digest(format!("armillary-key-v1\0{KeyId}\0{Secret}").as_bytes())
}

/// Compares a secret with its stored verifier in constant time.
pub fn Verify(Stored: &str, KeyId: &str, Secret: &str) -> bool {
    use subtle::ConstantTimeEq;
    let Presented = Verifier(KeyId, Secret);
    Stored.as_bytes().ct_eq(Presented.as_bytes()).into()
}

const PairingPrefix: &str = "arm_pair_";

fn PairingVerifier(Id: &str, Secret: &str) -> String {
    crate::Digest(format!("armillary-device-pairing-v1\0{Id}\0{Secret}").as_bytes())
}

pub fn IssuePairing() -> Result<IssuedKey> {
    Issue(PairingPrefix, PairingVerifier)
}

pub fn InvalidPairing() -> Fault {
    Fault::New(
        "Device.PairingInvalid",
        "Device pairing authorization is unavailable",
    )
}

/// Only a digest and a public selector cross the storage boundary.
pub struct PairingProof<'a> {
    pub Id: &'a str,
    Digest: String,
}

impl<'a> PairingProof<'a> {
    pub fn Parse(Bearer: &'a str) -> Result<Self> {
        let (Id, Secret) = Bearer
            .strip_prefix(PairingPrefix)
            .and_then(|Text| Text.split_once('_'))
            .ok_or_else(InvalidPairing)?;
        if Id.len() != 16
            || Secret.len() != 64
            || !Id
                .bytes()
                .chain(Secret.bytes())
                .all(|B| matches!(B,b'0'..=b'9'|b'a'..=b'f'))
        {
            return Err(InvalidPairing());
        }
        Ok(Self {
            Id,
            Digest: PairingVerifier(Id, Secret),
        })
    }
    pub fn ForBoot(mut self, Boot: &crate::Sandboxes::Boot) -> Self {
        self.Digest = Boot.Verifier(&self.Digest);
        self
    }
    pub fn Matches(&self, Stored: &str) -> bool {
        use subtle::ConstantTimeEq;
        self.Digest.as_bytes().ct_eq(Stored.as_bytes()).into()
    }
}
