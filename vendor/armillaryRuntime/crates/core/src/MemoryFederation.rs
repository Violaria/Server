//! Recipient-bound packets. A valid signature is not itself an authorization grant.
use crate::*;
use ring::{
    rand::SystemRandom,
    signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey},
};
use std::collections::BTreeSet;

const DOMAIN: &[u8] = b"armillaryMemoryTransfer\0";
pub const MAX_PACKET_BYTES: usize = 16_777_216;

fn invalid(message: &str) -> Fault {
    Fault::new("memory.federationInvalid", message)
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn unhex(hex: &str) -> Result<Vec<u8>> {
    if !hex.is_ascii() || !hex.len().is_multiple_of(2) {
        return Err(invalid("Invalid hexadecimal identity"));
    }
    hex.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            u8::from_str_radix(std::str::from_utf8(pair).expect("ASCII"), 16)
                .map_err(|_| invalid("Invalid hexadecimal identity"))
        })
        .collect()
}
fn key(bytes: &[u8]) -> Result<Ed25519KeyPair> {
    Ed25519KeyPair::from_pkcs8(bytes)
        .map_err(|_| Fault::new("memory.signingKey", "Stored signing identity is invalid"))
}
pub fn generateKey() -> Result<Vec<u8>> {
    Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map(|document| document.as_ref().to_vec())
        .map_err(|_| Fault::new("memory.signingKey", "Could not create signing identity"))
}
pub fn identity(authority: &str, bytes: &[u8]) -> Result<MemoryFederationIdentity> {
    let key = key(bytes)?;
    let public = key.public_key().as_ref();
    let out = MemoryFederationIdentity {
        authority: authority.into(),
        keyId: digest(public),
        publicKey: hex(public),
    };
    validateIdentity(&out)?;
    Ok(out)
}
pub fn validateIdentity(identity: &MemoryFederationIdentity) -> Result<()> {
    ValidateDocument("MemoryFederationIdentity", &json!(identity))
        .map_err(|_| invalid("Invalid federation identity"))?;
    if identity.keyId != digest(&unhex(&identity.publicKey)?) {
        return Err(invalid("Public key differs from pinned key digest"));
    }
    Ok(())
}
fn signedBytes(payload: &MemoryTransferPayload) -> Result<Vec<u8>> {
    ValidateDocument("MemoryTransferPayload", &json!(payload))
        .map_err(|_| invalid("Invalid packet payload"))?;
    let body = StableJson::toVec(payload).map_err(|_| invalid("Cannot encode packet"))?;
    if body.len() > MAX_PACKET_BYTES {
        return Err(Fault::new(
            "memory.quota",
            "Transfer packet exceeds serialized byte limit",
        ));
    }
    let mut out = Vec::with_capacity(DOMAIN.len() + body.len());
    out.extend_from_slice(DOMAIN);
    out.extend(body);
    Ok(out)
}
pub fn sign(
    authority: &str,
    bytes: &[u8],
    payload: MemoryTransferPayload,
) -> Result<MemorySignedTransfer> {
    let identity = identity(authority, bytes)?;
    let signature = hex(key(bytes)?.sign(&signedBytes(&payload)?).as_ref());
    Ok(MemorySignedTransfer {
        identity,
        payload,
        signature,
    })
}
pub fn verifySignature(
    packet: &MemorySignedTransfer,
    trusted: &MemoryFederationIdentity,
) -> Result<()> {
    validateIdentity(trusted)?;
    if &packet.identity != trusted {
        return Err(Fault::new(
            "memory.peer",
            "Packet signer differs from approved peer",
        ));
    }
    ValidateDocument("MemorySignedTransfer", &json!(packet))
        .map_err(|_| invalid("Invalid signed transfer"))?;
    UnparsedPublicKey::new(&ED25519, unhex(&trusted.publicKey)?)
        .verify(&signedBytes(&packet.payload)?, &unhex(&packet.signature)?)
        .map_err(|_| Fault::new("memory.signature", "Transfer signature verification failed"))
}
pub fn validateGrant(
    archive: &MemoryArchiveDefinition,
    local: &MemoryFederationIdentity,
    grant: &MemoryFederationGrantRequest,
    now: u64,
) -> Result<()> {
    ValidateDocument("MemoryFederationGrantRequest", &json!(grant))
        .map_err(|_| invalid("Invalid federation grant"))?;
    validateIdentity(local)?;
    validateIdentity(&grant.peer)?;
    if archive.identity.authority != local.authority
        || grant.peer.authority == local.authority
        || grant.peer.keyId == local.keyId
    {
        return Err(Fault::new(
            "memory.peer",
            "A federation grant requires distinct pinned authorities",
        ));
    }
    let (own, peer) = if grant.kind == "export" {
        (&grant.sourceSpace, &grant.destinationSpace)
    } else {
        (&grant.destinationSpace, &grant.sourceSpace)
    };
    if own != &archive.identity || peer.authority != grant.peer.authority {
        return Err(Fault::new(
            "memory.workspace",
            "Grant spaces differ from approved authority and archive",
        ));
    }
    if grant.expiresAtUnixMs <= now || grant.expiresAtUnixMs > now.saturating_add(30 * 86400 * 1000)
    {
        return Err(Fault::new(
            "memory.grantExpired",
            "Grant expiry must be within the next thirty days",
        ));
    }
    Ok(())
}
pub fn recordSource(record: &MemoryTransferRecord) -> &MemorySourceRef {
    match record {
        MemoryTransferRecord::Active(record) => &record.document.version.source,
        MemoryTransferRecord::Deleted(record) => &record.source,
    }
}
pub fn evidenceDigest(records: &[MemoryTransferRecord]) -> String {
    StableJson::digest(&json!(records))
}
pub fn destinationSourceId(grant: &str, source: &MemorySourceRef) -> String {
    format!(
        "transfer:{}",
        StableJson::digest(&json!([grant, source.space, source.sourceId]))
    )
}
/// Check a full, signed source-set refresh against a trusted receiving grant.
/// Monotonic grant/packet state is checked transactionally by the store.
pub fn validatePacket(
    packet: &MemorySignedTransfer,
    grant: &MemoryFederationGrantView,
    now: u64,
) -> Result<()> {
    ValidateDocument("MemoryFederationGrantView", &json!(grant))
        .map_err(|_| invalid("Invalid receiving grant snapshot"))?;
    let definition = &grant.definition;
    if definition.kind != "receive" {
        return Err(invalid("Export grant cannot accept a packet"));
    }
    verifySignature(packet, &definition.peer)?;
    let payload = &packet.payload;
    if payload.grantId != grant.id
        || payload.sourceSpace != definition.sourceSpace
        || payload.destinationSpace != definition.destinationSpace
        || payload.mode != definition.mode
        || payload.disconnect != definition.disconnect
        || payload.sessionId != definition.sessionId
        || payload.submissionKey != definition.submissionKey
    {
        return Err(Fault::new(
            "memory.grantMismatch",
            "Packet changes approved recipient, mode or scope",
        ));
    }
    if payload.issuedAtUnixMs > now.saturating_add(crate::Limits::FEDERATION_CLOCK_SKEW_MS)
        || payload.expiresAtUnixMs <= payload.issuedAtUnixMs
        || payload.expiresAtUnixMs
            > payload
                .issuedAtUnixMs
                .saturating_add(definition.leaseSeconds * 1000)
    {
        return Err(invalid(
            "Packet lease exceeds approved duration or clock bound",
        ));
    }
    if payload.state == "revoked" {
        if !payload.records.is_empty() {
            return Err(invalid("Revocation packet cannot carry source content"));
        }
        return Ok(()); // Authenticated revocation must still work after an offline lease expires.
    }
    if definition.expiresAtUnixMs <= now
        || payload.expiresAtUnixMs <= now
        || payload.expiresAtUnixMs > definition.expiresAtUnixMs
    {
        return Err(Fault::new(
            "memory.grantExpired",
            "Packet or receiving grant has expired",
        ));
    }
    let allowed: BTreeSet<_> = definition.sourceIds.iter().map(String::as_str).collect();
    let mut seen = BTreeSet::new();
    let mut bytes = 0usize;
    for record in &payload.records {
        let source = recordSource(record);
        if source.space != definition.sourceSpace
            || !allowed.contains(source.sourceId.as_str())
            || !seen.insert(source.sourceId.as_str())
        {
            return Err(Fault::new(
                "memory.grantMismatch",
                "Packet source is duplicate or outside the explicit source set",
            ));
        }
        if let MemoryTransferRecord::Active(record) = record {
            MemoryArchiveAccess::verifyDocument(&record.document)?;
            bytes = bytes
                .checked_add(record.document.content.len())
                .ok_or_else(|| invalid("Transfer byte count overflow"))?;
        }
    }
    if seen != allowed {
        return Err(invalid(
            "Full refresh omits an approved source or withdrawal",
        ));
    }
    if bytes as u64 > definition.maxBytes {
        return Err(Fault::new(
            "memory.quota",
            "Transfer exceeds grant byte limit",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn fixture() -> (Vec<u8>, MemoryFederationGrantView, MemorySignedTransfer) {
        let sourceKey = generateKey().unwrap();
        let peer = identity("source", &sourceKey).unwrap();
        let source:MemorySourceRef=serde_json::from_value(json!({"space":{"authority":"source","spaceId":"personal"},"sourceId":"note","revision":1,"epoch":1,"digest":digest("港口 7315".as_bytes())})).unwrap();
        let document:MemorySourceDocument=serde_json::from_value(json!({"version":{"source":source,"state":"active","actor":"user","provenance":{"kind":"document","recordId":"original"},"mediaType":"text/plain","bytes":"港口 7315".len()},"content":"港口 7315"})).unwrap();
        let grant:MemoryFederationGrantView=serde_json::from_value(json!({"id":"receive","revision":1,"archive":{"id":"target","revision":1},"workspaceId":"w","definition":{"operationId":"approve","kind":"receive","peer":peer,"sourceSpace":source.space,"destinationSpace":{"authority":"receiver","spaceId":"project"},"mode":"durable","sourceIds":["note"],"maxBytes":4096,"expiresAtUnixMs":100000,"leaseSeconds":60,"disconnect":"retain"},"state":"active","latestSequence":0})).unwrap();
        let payload:MemoryTransferPayload=serde_json::from_value(json!({"version":"1","exportId":"export","grantId":"receive","sourceSpace":source.space,"destinationSpace":grant.definition.destinationSpace,"mode":"durable","disconnect":"retain","sequence":1,"issuedAtUnixMs":1000,"expiresAtUnixMs":61000,"state":"active","records":[{"kind":"active","document":document}]})).unwrap();
        let packet = sign("source", &sourceKey, payload).unwrap();
        (sourceKey, grant, packet)
    }
    #[test]
    fn signedContentRequiresExplicitPeerRecipientAndExactSourceScope() {
        let (key, grant, packet) = fixture();
        validatePacket(&packet, &grant, 2000).unwrap();
        let mut changed = packet.clone();
        changed.payload.grantId = "someone-else".into();
        assert_eq!(
            validatePacket(&changed, &grant, 2000).unwrap_err().code,
            "memory.signature"
        );
        let changed = sign("source", &key, changed.payload).unwrap();
        assert_eq!(
            validatePacket(&changed, &grant, 2000).unwrap_err().code,
            "memory.grantMismatch"
        );
        let mut other = grant.clone();
        other.definition.peer = identity("source", &generateKey().unwrap()).unwrap();
        assert_eq!(
            validatePacket(&packet, &other, 2000).unwrap_err().code,
            "memory.peer"
        );
        let mut changed = packet.payload.clone();
        changed.records.push(changed.records[0].clone());
        assert_eq!(
            validatePacket(&sign("source", &key, changed).unwrap(), &grant, 2000)
                .unwrap_err()
                .code,
            "memory.grantMismatch"
        );
    }
    #[test]
    fn signedRefreshCannotExtendLeaseOrEscalateTransientRetention() {
        let (key, mut grant, packet) = fixture();
        assert_eq!(
            validatePacket(&packet, &grant, 61000).unwrap_err().code,
            "memory.grantExpired"
        );
        let mut changed = packet.payload.clone();
        changed.expiresAtUnixMs += 1;
        assert_eq!(
            validatePacket(&sign("source", &key, changed).unwrap(), &grant, 2000)
                .unwrap_err()
                .code,
            "memory.federationInvalid"
        );
        grant.definition.mode = "transient".into();
        grant.definition.disconnect = "omit".into();
        grant.definition.sessionId = Some("s".into());
        grant.definition.submissionKey = Some("one".into());
        assert_eq!(
            validatePacket(&packet, &grant, 2000).unwrap_err().code,
            "memory.grantMismatch"
        );
    }
    #[test]
    fn revocationIsVerifiableAfterDisconnectAndOriginalDigestIsEnforced() {
        let (key, grant, packet) = fixture();
        let mut changed = packet.payload.clone();
        changed.state = "revoked".into();
        changed.records.clear();
        validatePacket(&sign("source", &key, changed).unwrap(), &grant, 200000).unwrap();
        let mut changed = packet.payload.clone();
        if let MemoryTransferRecord::Active(record) = &mut changed.records[0] {
            record.document.content.push_str(" forged");
        }
        assert!(validatePacket(&sign("source", &key, changed).unwrap(), &grant, 2000).is_err());
        assert_eq!(
            identity("source", &key).unwrap(),
            identity("source", &key).unwrap()
        );
    }
}
