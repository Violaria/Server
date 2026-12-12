//! Materialize client images only after the caller, route and idempotency
//! key have been accepted. A continuation uses the saved bytes.
use super::*;
use ArmillaryDrivers::Research::Network::{EgressMode, Network, ParseUrl, Scope as FetchScope};
use ArmillaryServerPorts::{ArtifactPublisher, CallArtifacts};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeSet;

fn InvalidImage() -> Fault {
    Fault::New("Request.Invalid", "Invalid model input image")
}

pub(super) fn Check(
    Request: &ModelCallRequest,
    Model: &ModelContract,
    Preview: bool,
) -> Result<()> {
    let mut Count = 0;
    for Message in &Request.Messages {
        let mut Slots = BTreeSet::new();
        for Image in Message.Images.iter().flatten() {
            Count += 1;
            let Block = Message
                .Blocks
                .get(Image.Block as usize)
                .ok_or_else(InvalidImage)?;
            if Count > 16
                || Message.Role != "User"
                || Block.Kind != "Text"
                || Block.Text.as_deref() != Some("")
                || !Slots.insert(Image.Block)
            {
                return Err(InvalidImage());
            }
            if Preview || !Model.Capabilities.iter().any(|C| C == "ImageInput") {
                return Err(Fault::New(
                    "Call.InputUnsupported",
                    "Image input is unavailable for this model or preview",
                )
                .Param("Input", "Image"));
            }
        }
    }
    Ok(())
}

impl GatewayService {
    async fn ImageBytes(&self, Source: &str, Control: &Control) -> Result<Vec<u8>> {
        if let Some(Data) = Source.strip_prefix("data:") {
            let (Kind, Data) = Data.split_once(";base64,").ok_or_else(InvalidImage)?;
            if !matches!(Kind, "image/png" | "image/jpeg")
                || Data.len() > (LimitMediaAttachmentBytes as usize).div_ceil(3) * 4
            {
                return Err(InvalidImage());
            }
            return STANDARD.decode(Data).map_err(|_| InvalidImage());
        }
        let Url = ParseUrl(Source).map_err(|_| InvalidImage())?;
        if Url.scheme() != "https" || Url.fragment().is_some() {
            return Err(InvalidImage());
        }
        // Fail closed. Network checks all DNS answers, pins the destination
        // through CONNECT and sends neither provider credentials nor cookies.
        let Egress = self
            .Config
            .ResearchEgress
            .get("ModelImages")
            .filter(|E| E.Mode == EgressMode::RequiredProxy)
            .ok_or_else(|| {
                Fault::New(
                    "Call.InputUnsupported",
                    "HTTPS images require the ModelImages proxy",
                )
            })?;
        let Network = Network::New(Egress.clone(), self.Config.Secrets.clone())?;
        let Scope = FetchScope {
            PublicWeb: true,
            AllowedOrigins: vec![],
            AllowedPorts: vec![443],
            MaxWireBytes: LimitMediaAttachmentBytes as usize,
            MaxDecodedBytes: LimitMediaAttachmentBytes as usize,
            TimeoutMs: 15000,
        };
        let Response = Network
            .Get(&Url, &Scope, Default::default(), &Control.Cancel)
            .await?;
        if Response.Status != 200 {
            return Err(InvalidImage());
        }
        Ok(Response.Decoded)
    }

    pub(super) async fn ImportCallImages(
        &self,
        Id: &str,
        Request: &mut ModelCallRequest,
        Control: &Control,
    ) -> Result<()> {
        let mut Total = 0;
        for Message in &mut Request.Messages {
            for Image in Message.Images.take().into_iter().flatten() {
                let Bytes = self.ImageBytes(&Image.Url, Control).await?;
                Total += Bytes.len();
                if Bytes.len() > LimitMediaAttachmentBytes as usize || Total > 16 * 1024 * 1024 {
                    return Err(Fault::New(
                        "Attachment.Limit",
                        "Model images exceed their byte limit",
                    ));
                }
                let Decoder = crate::Attachments::AttachmentDecoders
                    .try_acquire()
                    .map_err(|_| Fault::New("Attachment.Busy", "Media decoders are busy"))?;
                let (Bytes, Media) = tokio::task::spawn_blocking(move || {
                    let _Decoder = Decoder;
                    let Media = ArmillaryDrivers::Media::Inspect(&Bytes)?;
                    Ok::<_, Fault>((Bytes, Media))
                })
                .await
                .map_err(|_| InvalidImage())??;
                if !Media.ContentType.starts_with("image/")
                    || (Image.Url.starts_with("data:")
                        && !Image
                            .Url
                            .starts_with(&format!("data:{};", Media.ContentType)))
                {
                    return Err(InvalidImage());
                }
                let Artifact = self
                    .Store
                    .Publish(
                        &CallArtifacts(Id),
                        &Bytes,
                        Media.ContentType,
                        Media.Properties,
                    )
                    .await?;
                let Block = Message
                    .Blocks
                    .get_mut(Image.Block as usize)
                    .ok_or_else(InvalidImage)?;
                Block.Kind = "Artifact".into();
                Block.Text = None;
                Block.Artifact = Some(Artifact);
            }
        }
        if Total > 0 {
            self.Store.SaveCallImages(Id, Request).await?;
        }
        Ok(())
    }
}
