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
        // External clients transfer bytes only. References belong to this Host.
        if Message.Blocks.iter().any(|B| {
            B.ToolResult
                .as_ref()
                .is_some_and(|T| !T.Artifacts.is_empty())
        }) {
            return Err(InvalidImage());
        }
        let mut Slots = BTreeSet::new();
        for Part in Message.Media.iter().flatten() {
            Count += 1;
            let Capability = match Part.ContentType.as_str() {
                "image/png" | "image/jpeg" | "image/webp" => "ImageInput",
                "application/pdf" => "DocumentInput",
                "audio/wav" => "AudioInput",
                _ => return Err(InvalidImage()),
            };
            let Block = Message
                .Blocks
                .get(Part.Block as usize)
                .ok_or_else(InvalidImage)?;
            let User = Message.Role == "User"
                && Block.Kind == "Text"
                && Block.Text.as_deref() == Some("")
                && Slots.insert(Part.Block);
            // A tool result can contain several images. Their wire order is significant.
            let Tool = Message.Role == "Tool"
                && Block.Kind == "ToolResult"
                && Block.ToolResult.is_some()
                && Capability == "ImageInput";
            if Count > 16 || !(User || Tool) {
                return Err(InvalidImage());
            }
            if Preview || !Model.Capabilities.iter().any(|C| C == Capability) {
                return Err(Fault::New(
                    "Call.InputUnsupported",
                    "Model does not accept this attachment",
                )
                .Param("Input", Capability));
            }
        }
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
            let mut Parts = Vec::new();
            for Part in Message.Media.take().into_iter().flatten() {
                Parts.push((
                    Part.Block,
                    Some(Part.ContentType),
                    STANDARD.decode(&Part.Data).map_err(|_| InvalidImage())?,
                ));
            }
            for Image in Message.Images.take().into_iter().flatten() {
                let Bytes = self.ImageBytes(&Image.Url, Control).await?;
                let Declared = Image
                    .Url
                    .strip_prefix("data:")
                    .and_then(|D| D.split_once(';'))
                    .map(|(Kind, _)| Kind.to_owned());
                Parts.push((Image.Block, Declared, Bytes));
            }
            for (Slot, Declared, Bytes) in Parts {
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
                    let Media = ArmillaryDrivers::Media::InspectAttachment(&Bytes)?;
                    Ok::<_, Fault>((Bytes, Media))
                })
                .await
                .map_err(|_| InvalidImage())??;
                if Declared
                    .as_deref()
                    .map_or(!Media.ContentType.starts_with("image/"), |Kind| {
                        Kind != Media.ContentType
                    })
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
                    .get_mut(Slot as usize)
                    .ok_or_else(InvalidImage)?;
                if let Some(Result) = &mut Block.ToolResult {
                    Result.Artifacts.push(Artifact);
                    continue;
                }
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

impl GatewayService {
    pub(super) async fn ExportCallMedia(
        &self,
        Call: &CallContext,
        Reply: &Message,
    ) -> Result<(Vec<ContentBlock>, Option<Vec<ModelCallMedia>>)> {
        use ArmillaryServerPorts::Native::ArtifactReader;
        let mut Blocks = Reply.Blocks.clone();
        let mut Media = Vec::new();
        let mut Total = 0;
        for (Index, Block) in Blocks.iter_mut().enumerate() {
            if let Some(Ref) = Block.Artifact.take() {
                if !Call.Inference().OwnsArtifact(&Ref.Owner) {
                    return Err(InvalidImage());
                }
                let Bytes = self
                    .Store
                    .Read(&Ref.Owner, &Ref, LimitMediaAttachmentBytes as usize)
                    .await?;
                Total += Bytes.len();
                if Total > 16 * 1024 * 1024 || Media.len() >= 16 {
                    return Err(Fault::New(
                        "Attachment.Limit",
                        "Model output exceeds the media limit",
                    ));
                }
                Media.push(ModelCallMedia {
                    Block: Index as u64,
                    ContentType: Ref.MediaType,
                    Data: STANDARD.encode(Bytes),
                });
                Block.Kind = "Text".into();
                Block.Text = Some(String::new());
            }
        }
        Ok((Blocks, (!Media.is_empty()).then_some(Media)))
    }
}
