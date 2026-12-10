use super::{transport, *};
use armillaryProtocol::{PtyOperation, PtyReply, PtyRequest, PtyView};
use std::path::Path;

/// Reconnects for each request. The caller keeps the exact identity and mutation
/// sequence across a lost response; this client never retries effects itself.
pub struct PtyClient {
    directory: PathBuf,
    identity: PtyIdentity,
}

impl PtyClient {
    pub fn new(directory: &Path, identity: PtyIdentity) -> Self {
        Self {
            directory: directory.to_owned(),
            identity,
        }
    }

    pub async fn request(&self, operation: PtyOperation) -> Result<PtyView> {
        let request = PtyRequest {
            identity: self.identity.clone(),
            operation,
        };
        armillaryProtocol::validate("PtyRequest", &serde_json::json!(request))
            .map_err(|_| fault("pty.request"))?;
        let mut stream = super::endpoint::connect(&self.directory, "holder.sock").await?;
        transport::write(&mut stream, &request).await?;
        match transport::read::<PtyReply>(&mut stream, "PtyReply").await? {
            PtyReply::View(reply) if reply.view.identity == self.identity => Ok(reply.view),
            PtyReply::View(_) => Err(fault("pty.identity")),
            PtyReply::Error(reply) => Err(fault(&reply.code)),
        }
    }
}
