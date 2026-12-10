//! Bounds on operator-supplied media attachments shared by both Host modes.
use crate::*;
use tokio::sync::Semaphore;

static ATTACHMENT_DECODERS: Semaphore = Semaphore::const_new(2);

impl Host {
    pub async fn listSessionMedia(
        &self,
        caller: &Caller,
        session: &str,
        before: Option<&str>,
    ) -> Result<MediaArtifactPage> {
        if !caller.hasScope(&Scope::SessionsRead) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Session read scope is required",
            ));
        }
        self.reach(caller, session).await?;
        let before = before
            .map(|entry| {
                entry
                    .parse::<i64>()
                    .ok()
                    .filter(|value| *value > 0 && value.to_string() == entry)
                    .ok_or_else(|| Fault::new("request.invalid", "Invalid media pagination cursor"))
            })
            .transpose()?;
        self.store.sessionMedia(session, before).await
    }

    pub async fn importSessionAttachment(
        &self,
        caller: &Caller,
        session: &str,
        bytes: Vec<u8>,
    ) -> Result<ArtifactRef> {
        if !caller.hasScope(&Scope::SessionsWrite) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Session write scope is required",
            ));
        }
        self.reach(caller, session).await?;
        if bytes.len() as u64 > LIMIT_MEDIA_ATTACHMENT_BYTES {
            return Err(Fault::new(
                "attachment.limit",
                "Media attachment exceeds its byte limit",
            ));
        }
        let decoder = ATTACHMENT_DECODERS
            .try_acquire()
            .map_err(|_| Fault::new("attachment.busy", "Media attachment decoders are busy"))?;
        let (bytes, media) = tokio::task::spawn_blocking(move || {
            let _decoder = decoder;
            let media = armillaryDrivers::media::inspectAttachment(&bytes)?;
            Ok::<_, Fault>((bytes, media))
        })
        .await
        .map_err(|error| Fault::new("attachment.decodeFailed", error.to_string()))??;
        let mut metadata = media.properties;
        metadata["kind"] = json!(match media.contentType {
            "audio/wav" => "audioAttachment",
            "application/pdf" => "documentAttachment",
            _ => "imageAttachment",
        });
        self.store
            .publishAttachment(session, &bytes, media.contentType, metadata)
            .await
    }
}
