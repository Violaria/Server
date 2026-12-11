//! Recipient-bound packets. A valid signature is not itself an authorization grant.
use crate::*;
use ring::{
    rand::SystemRandom,
    signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey},
};
use std::collections::BTreeSet;

const Domain: &[u8] = b"armillaryMemoryTransfer\0";
pub const MaxPacketBytes: usize = 16_777_216;

fn Invalid(Message: &str) -> Fault {
    Fault::New("Memory.FederationInvalid", Message)
}
fn Hex(Bytes: &[u8]) -> String {
    Bytes.iter().map(|Byte| format!("{Byte:02x}")).collect()
}
fn Unhex(Hex: &str) -> Result<Vec<u8>> {
    if !Hex.is_ascii() || !Hex.len().is_multiple_of(2) {
        return Err(Invalid("Invalid hexadecimal identity"));
    }
    Hex.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|Pair| {
            u8::from_str_radix(std::str::from_utf8(Pair).expect("ASCII"), 16)
                .map_err(|_| Invalid("Invalid hexadecimal identity"))
        })
        .collect()
}
fn Key(Bytes: &[u8]) -> Result<Ed25519KeyPair> {
    Ed25519KeyPair::from_pkcs8(Bytes)
        .map_err(|_| Fault::New("Memory.SigningKey", "Stored signing identity is invalid"))
}
pub fn GenerateKey() -> Result<Vec<u8>> {
    Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map(|Document| Document.as_ref().to_vec())
        .map_err(|_| Fault::New("Memory.SigningKey", "Could not create signing identity"))
}
pub fn Identity(Authority: &str, Bytes: &[u8]) -> Result<MemoryFederationIdentity> {
    let Key = Key(Bytes)?;
    let Public = Key.public_key().as_ref();
    let Out = MemoryFederationIdentity {
        Authority: Authority.into(),
        KeyId: Digest(Public),
        PublicKey: Hex(Public),
    };
    ValidateIdentity(&Out)?;
    Ok(Out)
}
pub fn ValidateIdentity(Identity: &MemoryFederationIdentity) -> Result<()> {
    ValidateDocument("MemoryFederationIdentity", &json!(Identity))
        .map_err(|_| Invalid("Invalid federation identity"))?;
    if Identity.KeyId != Digest(&Unhex(&Identity.PublicKey)?) {
        return Err(Invalid("Public key differs from pinned key digest"));
    }
    Ok(())
}
fn SignedBytes(Payload: &MemoryTransferPayload) -> Result<Vec<u8>> {
    ValidateDocument("MemoryTransferPayload", &json!(Payload))
        .map_err(|_| Invalid("Invalid packet payload"))?;
    let Body = StableJson::ToVec(Payload).map_err(|_| Invalid("Cannot encode packet"))?;
    if Body.len() > MaxPacketBytes {
        return Err(Fault::New(
            "Memory.Quota",
            "Transfer packet exceeds serialized byte limit",
        ));
    }
    let mut Out = Vec::with_capacity(Domain.len() + Body.len());
    Out.extend_from_slice(Domain);
    Out.extend(Body);
    Ok(Out)
}
pub fn Sign(
    Authority: &str,
    Bytes: &[u8],
    Payload: MemoryTransferPayload,
) -> Result<MemorySignedTransfer> {
    let Identity = Identity(Authority, Bytes)?;
    let Signature = Hex(Key(Bytes)?.sign(&SignedBytes(&Payload)?).as_ref());
    Ok(MemorySignedTransfer {
        Identity,
        Payload,
        Signature,
    })
}
pub fn VerifySignature(
    Packet: &MemorySignedTransfer,
    Trusted: &MemoryFederationIdentity,
) -> Result<()> {
    ValidateIdentity(Trusted)?;
    if &Packet.Identity != Trusted {
        return Err(Fault::New(
            "Memory.Peer",
            "Packet signer differs from approved peer",
        ));
    }
    ValidateDocument("MemorySignedTransfer", &json!(Packet))
        .map_err(|_| Invalid("Invalid signed transfer"))?;
    UnparsedPublicKey::new(&ED25519, Unhex(&Trusted.PublicKey)?)
        .verify(&SignedBytes(&Packet.Payload)?, &Unhex(&Packet.Signature)?)
        .map_err(|_| Fault::New("Memory.Signature", "Transfer signature verification failed"))
}
pub fn ValidateGrant(
    Archive: &MemoryArchiveDefinition,
    Local: &MemoryFederationIdentity,
    Grant: &MemoryFederationGrantRequest,
    Now: u64,
) -> Result<()> {
    ValidateDocument("MemoryFederationGrantRequest", &json!(Grant))
        .map_err(|_| Invalid("Invalid federation grant"))?;
    ValidateIdentity(Local)?;
    ValidateIdentity(&Grant.Peer)?;
    if Archive.Identity.Authority != Local.Authority
        || Grant.Peer.Authority == Local.Authority
        || Grant.Peer.KeyId == Local.KeyId
    {
        return Err(Fault::New(
            "Memory.Peer",
            "A federation grant requires distinct pinned authorities",
        ));
    }
    let (Own, Peer) = if Grant.Kind == "Export" {
        (&Grant.SourceSpace, &Grant.DestinationSpace)
    } else {
        (&Grant.DestinationSpace, &Grant.SourceSpace)
    };
    if Own != &Archive.Identity || Peer.Authority != Grant.Peer.Authority {
        return Err(Fault::New(
            "Memory.Workspace",
            "Grant spaces differ from approved authority and archive",
        ));
    }
    if Grant.ExpiresAtUnixMs <= Now || Grant.ExpiresAtUnixMs > Now.saturating_add(30 * 86400 * 1000)
    {
        return Err(Fault::New(
            "Memory.GrantExpired",
            "Grant expiry must be within the next thirty days",
        ));
    }
    Ok(())
}
pub fn RecordSource(Record: &MemoryTransferRecord) -> &MemorySourceRef {
    match Record {
        MemoryTransferRecord::Active(Record) => &Record.Document.Version.Source,
        MemoryTransferRecord::Deleted(Record) => &Record.Source,
    }
}
pub fn EvidenceDigest(Records: &[MemoryTransferRecord]) -> String {
    StableJson::Digest(&json!(Records))
}
pub fn DestinationSourceId(Grant: &str, Source: &MemorySourceRef) -> String {
    format!(
        "transfer:{}",
        StableJson::Digest(&json!([Grant, Source.Space, Source.SourceId]))
    )
}
/// Check a full, signed source-set refresh against a trusted receiving grant.
/// Monotonic grant/packet state is checked transactionally by the store.
pub fn ValidatePacket(
    Packet: &MemorySignedTransfer,
    Grant: &MemoryFederationGrantView,
    Now: u64,
) -> Result<()> {
    ValidateDocument("MemoryFederationGrantView", &json!(Grant))
        .map_err(|_| Invalid("Invalid receiving grant snapshot"))?;
    let Definition = &Grant.Definition;
    if Definition.Kind != "Receive" {
        return Err(Invalid("Export grant cannot accept a packet"));
    }
    VerifySignature(Packet, &Definition.Peer)?;
    let Payload = &Packet.Payload;
    if Payload.GrantId != Grant.Id
        || Payload.SourceSpace != Definition.SourceSpace
        || Payload.DestinationSpace != Definition.DestinationSpace
        || Payload.Mode != Definition.Mode
        || Payload.Disconnect != Definition.Disconnect
        || Payload.SessionId != Definition.SessionId
        || Payload.SubmissionKey != Definition.SubmissionKey
    {
        return Err(Fault::New(
            "Memory.GrantMismatch",
            "Packet changes approved recipient, mode or scope",
        ));
    }
    if Payload.IssuedAtUnixMs > Now.saturating_add(crate::Limits::FederationClockSkewMs)
        || Payload.ExpiresAtUnixMs <= Payload.IssuedAtUnixMs
        || Payload.ExpiresAtUnixMs
            > Payload
                .IssuedAtUnixMs
                .saturating_add(Definition.LeaseSeconds * 1000)
    {
        return Err(Invalid(
            "Packet lease exceeds approved duration or clock bound",
        ));
    }
    if Payload.State == "Revoked" {
        if !Payload.Records.is_empty() {
            return Err(Invalid("Revocation packet cannot carry source content"));
        }
        return Ok(()); // Authenticated revocation must still work after an offline lease expires.
    }
    if Definition.ExpiresAtUnixMs <= Now
        || Payload.ExpiresAtUnixMs <= Now
        || Payload.ExpiresAtUnixMs > Definition.ExpiresAtUnixMs
    {
        return Err(Fault::New(
            "Memory.GrantExpired",
            "Packet or receiving grant has expired",
        ));
    }
    let Allowed: BTreeSet<_> = Definition.SourceIds.iter().map(String::as_str).collect();
    let mut Seen = BTreeSet::new();
    let mut Bytes = 0usize;
    for Record in &Payload.Records {
        let Source = RecordSource(Record);
        if Source.Space != Definition.SourceSpace
            || !Allowed.contains(Source.SourceId.as_str())
            || !Seen.insert(Source.SourceId.as_str())
        {
            return Err(Fault::New(
                "Memory.GrantMismatch",
                "Packet source is duplicate or outside the explicit source set",
            ));
        }
        if let MemoryTransferRecord::Active(Record) = Record {
            MemoryArchiveAccess::VerifyDocument(&Record.Document)?;
            Bytes = Bytes
                .checked_add(Record.Document.Content.len())
                .ok_or_else(|| Invalid("Transfer byte count overflow"))?;
        }
    }
    if Seen != Allowed {
        return Err(Invalid(
            "Full refresh omits an approved source or withdrawal",
        ));
    }
    if Bytes as u64 > Definition.MaxBytes {
        return Err(Fault::New(
            "Memory.Quota",
            "Transfer exceeds grant byte limit",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn Fixture() -> (Vec<u8>, MemoryFederationGrantView, MemorySignedTransfer) {
        let SourceKey = GenerateKey().unwrap();
        let Peer = Identity("source", &SourceKey).unwrap();
        let Source:MemorySourceRef=serde_json::from_value(json!({"Space":{"Authority":"source","SpaceId":"Personal"},"SourceId":"note","Revision":1,"Epoch":1,"Digest":Digest("港口 7315".as_bytes())})).unwrap();
        let Document:MemorySourceDocument=serde_json::from_value(json!({"Version":{"Source":Source,"State":"Active","Actor":"User","Provenance":{"Kind":"Document","RecordId":"original"},"MediaType":"text/plain","Bytes":"港口 7315".len()},"Content":"港口 7315"})).unwrap();
        let Grant:MemoryFederationGrantView=serde_json::from_value(json!({"Id":"Receive","Revision":1,"Archive":{"Id":"target","Revision":1},"WorkspaceId":"w","Definition":{"OperationId":"Approve","Kind":"Receive","Peer":Peer,"SourceSpace":Source.Space,"DestinationSpace":{"Authority":"receiver","SpaceId":"Project"},"Mode":"Durable","SourceIds":["note"],"MaxBytes":4096,"ExpiresAtUnixMs":100000,"LeaseSeconds":60,"Disconnect":"Retain"},"State":"Active","LatestSequence":0})).unwrap();
        let Payload:MemoryTransferPayload=serde_json::from_value(json!({"Version":"1","ExportId":"Export","GrantId":"Receive","SourceSpace":Source.Space,"DestinationSpace":Grant.Definition.DestinationSpace,"Mode":"Durable","Disconnect":"Retain","Sequence":1,"IssuedAtUnixMs":1000,"ExpiresAtUnixMs":61000,"State":"Active","Records":[{"Kind":"Active","Document":Document}]})).unwrap();
        let Packet = Sign("source", &SourceKey, Payload).unwrap();
        (SourceKey, Grant, Packet)
    }
    #[test]
    fn SignedContentRequiresExplicitPeerRecipientAndExactSourceScope() {
        let (Key, Grant, Packet) = Fixture();
        ValidatePacket(&Packet, &Grant, 2000).unwrap();
        let mut Changed = Packet.clone();
        Changed.Payload.GrantId = "someone-else".into();
        assert_eq!(
            ValidatePacket(&Changed, &Grant, 2000).unwrap_err().Code,
            "Memory.Signature"
        );
        let Changed = Sign("source", &Key, Changed.Payload).unwrap();
        assert_eq!(
            ValidatePacket(&Changed, &Grant, 2000).unwrap_err().Code,
            "Memory.GrantMismatch"
        );
        let mut Other = Grant.clone();
        Other.Definition.Peer = Identity("source", &GenerateKey().unwrap()).unwrap();
        assert_eq!(
            ValidatePacket(&Packet, &Other, 2000).unwrap_err().Code,
            "Memory.Peer"
        );
        let mut Changed = Packet.Payload.clone();
        Changed.Records.push(Changed.Records[0].clone());
        assert_eq!(
            ValidatePacket(&Sign("source", &Key, Changed).unwrap(), &Grant, 2000)
                .unwrap_err()
                .Code,
            "Memory.GrantMismatch"
        );
    }
    #[test]
    fn SignedRefreshCannotExtendLeaseOrEscalateTransientRetention() {
        let (Key, mut Grant, Packet) = Fixture();
        assert_eq!(
            ValidatePacket(&Packet, &Grant, 61000).unwrap_err().Code,
            "Memory.GrantExpired"
        );
        let mut Changed = Packet.Payload.clone();
        Changed.ExpiresAtUnixMs += 1;
        assert_eq!(
            ValidatePacket(&Sign("source", &Key, Changed).unwrap(), &Grant, 2000)
                .unwrap_err()
                .Code,
            "Memory.FederationInvalid"
        );
        Grant.Definition.Mode = "Transient".into();
        Grant.Definition.Disconnect = "Omit".into();
        Grant.Definition.SessionId = Some("s".into());
        Grant.Definition.SubmissionKey = Some("one".into());
        assert_eq!(
            ValidatePacket(&Packet, &Grant, 2000).unwrap_err().Code,
            "Memory.GrantMismatch"
        );
    }
    #[test]
    fn RevocationIsVerifiableAfterDisconnectAndOriginalDigestIsEnforced() {
        let (Key, Grant, Packet) = Fixture();
        let mut Changed = Packet.Payload.clone();
        Changed.State = "Revoked".into();
        Changed.Records.clear();
        ValidatePacket(&Sign("source", &Key, Changed).unwrap(), &Grant, 200000).unwrap();
        let mut Changed = Packet.Payload.clone();
        if let MemoryTransferRecord::Active(Record) = &mut Changed.Records[0] {
            Record.Document.Content.push_str(" forged");
        }
        assert!(ValidatePacket(&Sign("source", &Key, Changed).unwrap(), &Grant, 2000).is_err());
        assert_eq!(
            Identity("source", &Key).unwrap(),
            Identity("source", &Key).unwrap()
        );
    }
}
