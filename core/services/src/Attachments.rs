//! Bounds on operator-supplied media attachments shared by both Host modes.
use crate::*;
use tokio::sync::Semaphore;

pub(crate) static AttachmentDecoders: Semaphore = Semaphore::const_new(2);

impl ServerCore {
    pub async fn ListSessionMedia(
        &self,
        Caller: &Caller,
        Session: &str,
        Before: Option<&str>,
    ) -> Result<MediaArtifactPage> {
        if !Caller.HasScope(&Scope::SessionsRead) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Session read scope is required",
            ));
        }
        self.Identity.Reach(Caller, Session).await?;
        let Before = Before
            .map(|Entry| {
                Entry
                    .parse::<i64>()
                    .ok()
                    .filter(|Value| *Value > 0 && Value.to_string() == Entry)
                    .ok_or_else(|| Fault::New("Request.Invalid", "Invalid media pagination cursor"))
            })
            .transpose()?;
        self.Store.SessionMedia(Session, Before).await
    }

    pub async fn ImportSessionAttachment(
        &self,
        Caller: &Caller,
        Session: &str,
        Bytes: Vec<u8>,
    ) -> Result<ArtifactRef> {
        if !Caller.HasScope(&Scope::SessionsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Session write scope is required",
            ));
        }
        self.Identity.Reach(Caller, Session).await?;
        if Bytes.len() as u64 > LimitMediaAttachmentBytes {
            return Err(Fault::New(
                "Attachment.Limit",
                "Media attachment exceeds its byte limit",
            ));
        }
        let Decoder = AttachmentDecoders
            .try_acquire()
            .map_err(|_| Fault::New("Attachment.Busy", "Media attachment decoders are busy"))?;
        let (Bytes, Media) = tokio::task::spawn_blocking(move || {
            let _Decoder = Decoder;
            let Media = ArmillaryDrivers::Media::InspectAttachment(&Bytes)?;
            Ok::<_, Fault>((Bytes, Media))
        })
        .await
        .map_err(|Error| Fault::New("Attachment.DecodeFailed", Error.to_string()))??;
        let mut Metadata = Media.Properties;
        Metadata["Kind"] = json!(match Media.ContentType {
            "audio/wav" => "AudioAttachment",
            "application/pdf" => "DocumentAttachment",
            _ => "ImageAttachment",
        });
        self.Store
            .PublishAttachment(Session, &Bytes, Media.ContentType, Metadata)
            .await
    }
}
