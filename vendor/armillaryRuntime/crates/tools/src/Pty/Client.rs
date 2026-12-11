use super::{Transport, *};
use ArmillaryProtocol::{PtyOperation, PtyReply, PtyRequest, PtyView};
use std::path::Path;

/// Reconnects for each request. The caller keeps the exact identity and mutation
/// sequence across a lost response; this client never retries effects itself.
pub struct PtyClient {
    Directory: PathBuf,
    Identity: PtyIdentity,
}

impl PtyClient {
    pub fn New(Directory: &Path, Identity: PtyIdentity) -> Self {
        Self {
            Directory: Directory.to_owned(),
            Identity,
        }
    }

    pub async fn Request(&self, Operation: PtyOperation) -> Result<PtyView> {
        let Request = PtyRequest {
            Identity: self.Identity.clone(),
            Operation,
        };
        ArmillaryProtocol::ValidateDocument("PtyRequest", &serde_json::json!(Request))
            .map_err(|_| Fault("Pty.Request"))?;
        let mut Stream = super::Endpoint::Connect(&self.Directory, "holder.sock").await?;
        Transport::Write(&mut Stream, &Request).await?;
        match Transport::Read::<PtyReply>(&mut Stream, "PtyReply").await? {
            PtyReply::View(Reply) if Reply.View.Identity == self.Identity => Ok(Reply.View),
            PtyReply::View(_) => Err(Fault("Pty.Identity")),
            PtyReply::Error(Reply) => Err(Fault(&Reply.Code)),
        }
    }
}
