use super::*;
use ArmillaryProtocol::ModelCallInput;
use ArmillaryServerPorts::NativeTools::ModelToolMode;
use base64::{Engine, engine::general_purpose::STANDARD};

pub(super) fn Base(
    C: &InferenceContext<'_>,
    Tools: &[ToolSpec],
    Remaining: u64,
) -> Result<ModelCallRequest> {
    let Model = Contract(C.Binding)?;
    if let Some(Controls) = C.Controls {
        ArmillaryServerPorts::ModelControls::ValidateOffered(&Model.Controls, Controls)?
    }
    if (!Tools.is_empty() && !Model.Inputs.contains(&ModelCallInput::Tools))
        || (C.OutputSchema().is_some() && !Model.Inputs.contains(&ModelCallInput::OutputSchema))
    {
        return Err(Fault::New(
            "Call.InputUnsupported",
            "Remote contract does not support the requested input",
        ));
    }
    let mut Allowed = Vec::new();
    if matches!(C.ModelTools, ModelToolMode::Authorized) {
        for P in Model
            .Terms
            .into_iter()
            .flatten()
            .flat_map(|T| T.NativeTools)
        {
            if C.AuthorizesNativeTool(&P.Driver, &json!(P.Tool)) && !Allowed.contains(&P) {
                Allowed.push(P)
            }
        }
    }
    Ok(ModelCallRequest {
        System: C.System().map(str::to_owned),
        Messages: vec![],
        After: None,
        Tools: (!Tools.is_empty()).then(|| {
            Tools
                .iter()
                .map(|T| ModelCallTool {
                    Name: T.Name.clone(),
                    Description: T.Description.clone(),
                    InputSchema: T.InputSchema.clone(),
                })
                .collect()
        }),
        OutputSchema: C.OutputSchema().cloned(),
        Controls: C.Controls.cloned(),
        MaxOutputTokens: Some(Remaining.min(Model.MaxOutputTokens)),
        ExpectedRevision: Some(Model.Revision),
        Via: None,
        AllowedNativeTools: Some(Allowed),
    })
}
impl ArmillaryDriver {
    pub(super) async fn Body(
        &self,
        C: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ModelCallRequest> {
        let mut Body = Base(C, Tools, Remaining)?;
        let mut Start = 0;
        for (Index, M) in Messages.iter().enumerate().rev() {
            if M.Native.is_some()
                && let Some(P) = self.Responses.Replay(C, M, Format).await?
            {
                if P.Continuation["Host"] != StableJson::Digest(&json!(C.Instance.Endpoint)) {
                    return Err(Error("Remote Host changed since previous call"));
                }
                Body.After = Some(
                    P.Continuation["CallId"]
                        .as_str()
                        .ok_or_else(|| Error("Missing remote continuation"))?
                        .to_owned(),
                );
                Start = Index + 1;
                break;
            }
        }
        let mut Total = 0;
        for M in &Messages[Start..] {
            let mut Blocks = M.Blocks.clone();
            let mut Media = Vec::new();
            for (Index, B) in Blocks.iter_mut().enumerate() {
                if B.NativeTool.is_some() {
                    return Err(Error("Missing original call for provider tool evidence"));
                }
                let mut Artifacts = Vec::new();
                if let Some(A) = B.Artifact.take() {
                    Artifacts.push(A);
                    B.Kind = "Text".into();
                    B.Text = Some(String::new());
                }
                if let Some(Result) = &mut B.ToolResult {
                    Artifacts.append(&mut Result.Artifacts)
                }
                for A in Artifacts {
                    let Bytes = self.Responses.ReadMedia(C, &A).await?;
                    Total += Bytes.len();
                    if Total > 16 * 1024 * 1024 {
                        return Err(Error("Model attachments exceed the call limit"));
                    }
                    Media.push(ModelCallMedia {
                        Block: Index as u64,
                        ContentType: A.MediaType,
                        Data: STANDARD.encode(Bytes),
                    });
                }
            }
            Body.Messages.push(ModelCallMessage {
                Role: M.Role.clone(),
                Blocks,
                Images: None,
                Media: (!Media.is_empty()).then_some(Media),
            });
        }
        ArmillaryProtocol::ValidateDocument("ModelCallRequest", &json!(Body))
            .map_err(|_| Error("Invalid native call input"))?;
        Ok(Body)
    }
    pub(super) async fn Output(
        &self,
        C: &InferenceContext<'_>,
        Call: &ModelCall,
    ) -> Result<ModelOutput> {
        let Output = Call
            .Output
            .as_ref()
            .filter(|O| O.Role == "Assistant" && O.Images.is_none())
            .ok_or_else(|| Error("Missing remote assistant response"))?;
        let mut Blocks = Output.Blocks.clone();
        if Blocks
            .iter()
            .any(|B| B.Artifact.is_some() || B.ToolResult.is_some())
        {
            return Err(Error("Unexpected remote artifact reference or tool result"));
        }
        let mut Total = 0;
        for Slot in Output.Media.iter().flatten() {
            let B = Blocks
                .get_mut(Slot.Block as usize)
                .filter(|B| B.Kind == "Text" && B.Text.as_deref() == Some(""))
                .ok_or_else(|| Error("Invalid remote media slot"))?;
            let Bytes = STANDARD
                .decode(&Slot.Data)
                .map_err(|_| Error("Invalid remote media"))?;
            Total += Bytes.len();
            if Total > 16 * 1024 * 1024 {
                return Err(Error("Oversize remote media"));
            }
            B.Artifact = Some(
                self.Responses
                    .PublishMedia(C, &Bytes, &Slot.ContentType, Format, &json!(Slot.Block))
                    .await?,
            );
            B.Kind = "Artifact".into();
            B.Text = None;
        }
        let Count = Call
            .Usage
            .iter()
            .flat_map(|U| &U.Quantities)
            .find(|Q| Q.Metric == "Output")
            .and_then(|Q| Q.Quantity.as_ref()?.parse().ok());
        let OutputTokens = match Count {
            Some(Value) => Value,
            None => super::super::EstimatedTokens(&json!(Blocks))?,
        };
        let Message = Message {
            Id: ArmillaryServerPorts::Id(),
            Role: "Assistant".into(),
            Blocks,
            Source: None,
            Skill: None,
            Native: None,
        };
        let Payload=NativeResponsePayload{Version:"1".into(),Events:vec![],Response:Some(json!({"Id":Call.Id,"Model":Call.Model,"StopReason":Call.StopReason,"After":Call.After}).to_string()),
            Continuation:json!({"CallId":Call.Id,"Host":StableJson::Digest(&json!(C.Instance.Endpoint))})};
        Ok(ModelOutput {
            Message: self.Responses.Capture(C, Message, Format, &Payload).await?,
            OutputTokens,
        })
    }
}
