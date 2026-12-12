//! GenerateContent keeps parts and thought signatures in their native form.
use super::*;
use crate::{
    Parameters::{ParameterLayer, ParameterPlan},
    Recipes::{FieldConstraint, OutputBudget},
};
use ArmillaryProtocol::{Message, ModelBinding};
use ArmillaryServerPorts::ModelControls::ControlValues;
use ArmillaryServerPorts::{ModelOutcome, ModelOutput, Native::NativeResponses, ToolSpec};
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub struct GeminiDriver {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
}
pub(super) fn Base(Endpoint: &str) -> String {
    let Trimmed = Endpoint.trim_end_matches('/');
    if Trimmed.ends_with("/v1beta") || Trimmed.ends_with("/v1") {
        Trimmed.into()
    } else {
        format!("{Trimmed}/v1beta")
    }
}
fn Endpoint(Instance: &BackendInstance, Binding: &ModelBinding) -> Result<String> {
    // A model may be bound with or without the `models/` resource prefix.
    let Name = Binding
        .ProviderModel
        .strip_prefix("models/")
        .unwrap_or(&Binding.ProviderModel);
    if Name.is_empty()
        || !Name
            .bytes()
            .all(|Byte| Byte.is_ascii_alphanumeric() || b"-_.".contains(&Byte))
        || Name == "."
        || Name == ".."
    {
        return Err(Fault::New(
            "Model.Identity",
            "GenerateContent requires a model ID, not an arbitrary URL path",
        ));
    }
    let Action = if Instance.Parameters["Stream"] == false {
        "generateContent"
    } else {
        "streamGenerateContent"
    };
    Ok(format!(
        "{}/models/{Name}:{Action}{}",
        Base(&Instance.Endpoint),
        if Action == "streamGenerateContent" {
            "?alt=sse"
        } else {
            ""
        }
    ))
}
fn Assemble(ParameterPlan: ParameterPlan) -> Result<ParameterLayer> {
    let mut Used = BTreeSet::new();
    let mut Safety = vec![];
    for (Key, Value) in &ParameterPlan.AdapterParameters {
        if let Some(Category) = Key.strip_prefix("safety_") {
            let Threshold = match Value.as_str() {
                Some("off") => "OFF",
                Some("none") => "BLOCK_NONE",
                Some("only_high") => "BLOCK_ONLY_HIGH",
                Some("medium_and_above") => "BLOCK_MEDIUM_AND_ABOVE",
                Some("low_and_above") => "BLOCK_LOW_AND_ABOVE",
                _ => {
                    return Err(Fault::New(
                        "Model.Parameter",
                        "Unknown safety form value; use native JSON for new provider values",
                    ));
                }
            };
            Safety.push(json!({"category":format!("HARM_CATEGORY_{}",Category.to_ascii_uppercase()),"threshold":Threshold}));
            Used.insert(Key.clone());
        }
    }
    let Fields = if Safety.is_empty() {
        json!({})
    } else {
        json!({"safetySettings":Safety})
    };
    ParameterPlan.Finish(&Used, Fields, vec![])
}
fn Validate(Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<()> {
    for Message in Messages {
        ArmillaryServerPorts::Native::ValidateReplay(Context, Message, GeminiDriver::Format)?;
        if !["User", "Assistant", "Tool"].contains(&Message.Role.as_str()) {
            return Err(Error("Unsupported GenerateContent history role"));
        }
        for Block in &Message.Blocks {
            let Allowed = match Block.Kind.as_str() {
                "Artifact" => Message.Role == "User",
                "NativeTool" => Message.Role == "Assistant",
                _ => true,
            };
            if !Allowed {
                return Err(Error("Unsupported GenerateContent history block"));
            }
        }
    }
    Ok(())
}
/// The grant name of a built-in tool declaration such as `{"googleSearch":{}}`.
fn BuiltInTool(Tool: &Value) -> Option<String> {
    let Fields = Tool.as_object().filter(|Fields| Fields.len() == 1)?;
    let (Name, Settings) = Fields.iter().next()?;
    (ProviderTools::Known("Gemini", Name) && Settings.is_object()).then(|| Name.clone())
}
/// Gemini refuses audio and PDFs in a request that declares code execution
/// ("The mime type: application/pdf is not supported for code execution"), so
/// such a request leaves that tool out.
fn WithoutCodeExecution(Body: &mut Value) {
    let Some(Tools) = Body["tools"].as_array_mut() else {
        return;
    };
    Tools.retain(|Tool| Tool.get("codeExecution").is_none());
    let Hosted = Tools
        .iter()
        .any(|Tool| Tool.get("functionDeclarations").is_none());
    let Functions = Tools
        .iter()
        .any(|Tool| Tool.get("functionDeclarations").is_some());
    if !(Hosted && Functions)
        && let Some(Config) = Body["toolConfig"].as_object_mut()
    {
        Config.remove("includeServerSideToolInvocations");
        if Config.is_empty() {
            Body.as_object_mut()
                .expect("request object")
                .remove("toolConfig");
        }
    }
    if Body["tools"].as_array().is_some_and(Vec::is_empty) {
        Body.as_object_mut()
            .expect("request object")
            .remove("tools");
    }
}
#[async_trait]
impl NativeApi for GeminiDriver {
    fn OutputSchema(&self, Schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        Some(vec![
            (
                "/generationConfig/responseMimeType",
                json!("application/json"),
            ),
            ("/generationConfig/responseJsonSchema", Schema.clone()),
        ])
    }
    const Id: &'static str = "Gemini";
    const Family: &'static str = "Gemini";
    /// Implicit caching keeps a prefix for minutes.
    const PromptCacheSeconds: Option<u64> = Some(300);
    const ImplementationDigest: &'static str =
        "16686183c00fce21acf03a81fd2fc348a54224b5d07f9f891726ef685dece6b6";
    const Format: &'static str = "gemini.generateContent";
    const Protocol: &'static str = "generateContent";
    /// Gemini API "Troubleshooting guide", backend error codes: 403
    /// PERMISSION_DENIED, 404 NOT_FOUND, 429 RESOURCE_EXHAUSTED and 503
    /// UNAVAILABLE (the service is overloaded). Each rejects the request before
    /// generation, so a route may try its next candidate.
    const Refusals: &'static [u16] = &[403, 404, 429, 503];
    const Media: &'static [&'static str] = &["ImageInput", "DocumentInput", "AudioInput"];
    const Profiles: &'static [&'static str] = &[HostedTools::Profile];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Responses(&self) -> &NativeResponses {
        &self.Responses
    }
    /// The stream mode selects the endpoint, so it is an instance parameter here,
    /// as is the cached content kept for each Session.
    fn Manifest(&self) -> DriverManifest {
        let mut Manifest = Manifest(
            Self::Id,
            Self::Family,
            Self::Protocol,
            Self::Version,
            Self::Meters,
            Self::Profiles,
            Self::Media,
        );
        let Properties = &mut Manifest
            .InstanceParametersSchema
            .as_mut()
            .expect("native schema")["properties"];
        Properties["Stream"] = json!({"type":"boolean"});
        for (Name, Schema) in super::GeminiCache::ParameterSchemas() {
            Properties[Name] = Schema;
        }
        Manifest.PromptCacheSeconds = Self::PromptCacheSeconds;
        Manifest
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        let mut Index = Instance.clone();
        if let Some(Parameters) = Index.Parameters.as_object_mut() {
            if let Some(Value) = Parameters.remove("Stream")
                && !Value.is_boolean()
            {
                return Err(Fault::New("Instance.Parameters", "Stream must be boolean"));
            }
            super::GeminiCache::TakeParameters(Parameters)?;
        }
        ValidateInstance(&self.Transport, &Index, Self::Id, Self::Meters)
    }
    fn NamedTools(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
    ) -> Result<Vec<String>> {
        let Recipe = crate::Recipes::Resolve(&self.Manifest(), Instance, Binding, None, Assemble)?;
        Ok(
            Recipe.Parameters["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect(),
        )
    }
    fn Prepare(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
        Controls: Option<&ControlValues>,
        Tools: &[ToolSpec],
        Remaining: u64,
        Context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        self.ValidateInstance(Instance)?;
        Endpoint(Instance, Binding)?;
        let mut Recipe =
            crate::Recipes::Resolve(&self.Manifest(), Instance, Binding, Controls, Assemble)?;
        let Hosted = HostedTools::Declarations(
            &mut Recipe.Parameters,
            Binding,
            Controls,
            Context,
            Self::Id,
            BuiltInTool,
        )?;
        for Name in [
            "model",
            "contents",
            "systemInstruction",
            "tools",
            "stream",
            "cachedContent",
        ] {
            if Recipe.Parameters.get(Name).is_some() {
                return Err(Fault::New(
                    "Model.ParameterOwned",
                    "GenerateContent context, identity and transport belong to Runtime",
                )
                .Param("Path", Name));
            }
        }
        if Recipe.Query.iter().any(|Query| Query.Name == "alt") {
            return Err(Fault::New(
                "Model.RequestQuery",
                "GenerateContent transport owns the alt query option",
            ));
        }
        let Generation = &Recipe.Parameters["generationConfig"];
        if Generation
            .get("candidateCount")
            .is_some_and(|Value| Value != 1)
            || Generation
                .get("responseModalities")
                .is_some_and(|Value| Value != &json!(["TEXT"]))
        {
            return Err(Fault::New(
                "Model.ProfileUnsupported",
                "GenerateContent candidates or media require another profile",
            ));
        }
        let Config = &Recipe.Parameters["toolConfig"]["functionCallingConfig"];
        if Config["streamFunctionCallArguments"] == true {
            return Err(Fault::New(
                "Model.ProfileUnsupported",
                "Partial function arguments require another GenerateContent profile",
            ));
        }
        if let Some(Names) = Config.get("allowedFunctionNames")
            && !Names.as_array().is_some_and(|Names| {
                Names.iter().all(|Value| {
                    Value
                        .as_str()
                        .is_some_and(|Name| Tools.iter().any(|Tool| Tool.Name == Name))
                })
            })
        {
            return Err(Fault::New(
                "Model.ToolAuthority",
                "GenerateContent tool choice is outside supplied tools",
            ));
        }
        let mut Owned = json!({"contents":[]});
        let mut Declarations = vec![];
        if !Tools.is_empty() {
            Declarations.push(json!({"functionDeclarations":Tools.iter().map(|Tool|json!({"name":Tool.Name,"description":Tool.Description,"parametersJsonSchema":Tool.InputSchema})).collect::<Vec<_>>()}));
        }
        // Built-in tools next to function calling report their calls as parts.
        if !Hosted.is_empty() && !Declarations.is_empty() {
            Recipe.Parameters["toolConfig"]["includeServerSideToolInvocations"] = json!(true);
        }
        Declarations.extend(Hosted);
        if !Declarations.is_empty() {
            Owned["tools"] = json!(Declarations);
        }
        let Schema = SchemaConstraints(self, Context)?;
        let Constraints: Vec<_> = Schema
            .iter()
            .map(|(Pointer, Value)| FieldConstraint {
                Pointer,
                Value: Value.clone(),
            })
            .collect();
        Recipe.Finish(
            Owned,
            &Constraints,
            OutputBudget {
                Pointer: "/generationConfig/maxOutputTokens",
                Maximum: Binding.MaxOutputTokens,
                Remaining,
            },
        )
    }
    fn ValidateHistory(&self, Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<()> {
        Validate(Context, Messages)
    }
    async fn Encode(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Request: &mut EffectiveRequest,
    ) -> Result<()> {
        let Media =
            Media::Media::Load(Context, &self.Responses, Messages, Self::Media, true).await?;
        let mut Items = vec![];
        let mut Calls = BTreeMap::<String, (String, Option<String>)>::new();
        for Entry in History::Prefix(Context, Messages)? {
            if Entry["role"] == "system" {
                Request.Body["systemInstruction"] = json!({"parts":[{"text":Entry["content"]}]});
            } else {
                Items.push(json!({"role":"user","parts":[{"text":Entry["content"]}]}));
            }
        }
        for Message in Messages {
            if let Some(Payload) = self
                .Responses
                .Replay(Context, Message, Self::Format)
                .await?
            {
                let Content = &Payload.Continuation["content"];
                if Content["role"] != "model" || !Content["parts"].is_array() {
                    return Err(Error("GenerateContent continuation is missing model parts"));
                }
                for Call in Payload.Continuation["toolCalls"]
                    .as_array()
                    .ok_or_else(|| Error("GenerateContent continuation call mapping missing"))?
                {
                    let Id = Call["callId"]
                        .as_str()
                        .ok_or_else(|| Error("Invalid continuation call ID"))?;
                    let Name = Call["name"]
                        .as_str()
                        .ok_or_else(|| Error("Invalid continuation function name"))?;
                    Calls.insert(
                        Id.into(),
                        (Name.into(), Call["nativeId"].as_str().map(str::to_owned)),
                    );
                }
                Items.push(Content.clone());
                continue;
            }
            let (mut Attached, mut Parts) = (vec![], vec![]);
            for Block in &Message.Blocks {
                match Block.Kind.as_str() {
                    "Artifact" => {
                        let Reference = Block
                            .Artifact
                            .as_ref()
                            .ok_or_else(|| Error("Missing artifact"))?;
                        match Media.Base64(Reference) {
                            Some(Data) => Attached.push(
                                json!({"inlineData":{"mimeType":Reference.MediaType,"data":Data}}),
                            ),
                            None => Parts.push(json!({"text":Media::Descriptor(Reference)})),
                        }
                    }
                    "NativeTool" => {
                        let Activity = Block
                            .NativeTool
                            .as_ref()
                            .ok_or_else(|| Error("Missing provider tool activity"))?;
                        Parts.push(json!({"text":Media::ActivityText(Activity)}));
                    }
                    "Text" => Parts.push(
                        json!({"text":Block.Text.as_deref().ok_or_else(||Error("Missing text"))?}),
                    ),
                    "Reasoning" => {}
                    "ToolCall" => {
                        let Call = Block
                            .ToolCall
                            .as_ref()
                            .ok_or_else(|| Error("Missing function call"))?;
                        Calls.insert(Call.Id.clone(), (Call.Name.clone(), None));
                        Parts
                            .push(json!({"functionCall":{"name":Call.Name,"args":Call.Arguments}}));
                    }
                    "ToolResult" => {
                        let Result = Block
                            .ToolResult
                            .as_ref()
                            .ok_or_else(|| Error("Missing function result"))?;
                        let (Name, Id) = Calls
                            .get(&Result.CallId)
                            .filter(|(Name, _)| Name == &Result.Name)
                            .ok_or_else(|| {
                                Error("Function result has no matching GenerateContent call")
                            })?;
                        let Body = if Result.Content.is_object() {
                            Result.Content.clone()
                        } else {
                            json!({"output":Result.Content})
                        };
                        let mut Part = json!({"functionResponse":{"name":Name,"response":if Result.IsError{json!({"error":Body})}else{Body}}});
                        if let Some(Id) = Id {
                            Part["functionResponse"]["id"] = json!(Id);
                        }
                        let Images = Media.ToolImages(&Result.Artifacts);
                        if !Images.is_empty() {
                            Part["functionResponse"]["parts"] = json!(Images.into_iter().map(|Reference| json!({"inlineData":{"mimeType":Reference.MediaType,"displayName":Reference.Id,"data":Media.Base64(Reference).expect("loaded image")}})).collect::<Vec<_>>());
                        }
                        Parts.push(Part);
                    }
                    _ => return Err(Error("Unsupported GenerateContent history block")),
                }
            }
            Attached.extend(Parts);
            let Parts = Attached;
            if !Parts.is_empty() {
                Items.push(
                    json!({"role":if Message.Role=="Assistant"{"model"}else{"user"},"parts":Parts}),
                );
            }
        }
        if Items.iter().any(|Item| {
            Item["parts"].as_array().is_some_and(|Parts| {
                Parts.iter().any(|Part| {
                    Part["inlineData"]["mimeType"]
                        .as_str()
                        .is_some_and(|Kind| Kind.starts_with("audio/") || Kind == "application/pdf")
                })
            })
        }) {
            WithoutCodeExecution(&mut Request.Body);
        }
        Request.Body["contents"] = json!(Items);
        Ok(())
    }
    /// `countTokens` with the whole GenerateContent request, so the system instruction and
    /// tools are counted too.
    async fn Measure(
        &self,
        Context: &InferenceContext<'_>,
        Request: &EffectiveRequest,
    ) -> Result<ArmillaryProtocol::ContextMeasurement> {
        Endpoint(Context.Instance, Context.Binding)?;
        let Name = Context
            .Binding
            .ProviderModel
            .strip_prefix("models/")
            .unwrap_or(&Context.Binding.ProviderModel);
        let mut Inner = Request.Body.clone();
        Inner["model"] = json!(format!("models/{Name}"));
        let Url = format!(
            "{}/models/{Name}:countTokens",
            Base(&Context.Instance.Endpoint)
        );
        let Count = ProviderCount(
            &self.Transport,
            Context,
            &Url,
            Request,
            json!({ "generateContentRequest": Inner }),
            Some("x-goog-api-key"),
            "/totalTokens",
        )
        .await;
        Counted(Context, Request, Count)
    }
    /// With a cached content of the Session, the request names it in place of
    /// its system instruction and tools; one the provider no longer has is
    /// created again and the request sent once more.
    async fn Send(
        &self,
        Context: &InferenceContext<'_>,
        mut Request: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Url = Endpoint(Context.Instance, Context.Binding)?;
        let Streaming = Context.Instance.Parameters["Stream"] != false;
        let Cache = super::GeminiCache::Cache::Open(
            self.Responses.CachedContents(),
            &self.Transport,
            Context,
            &Request,
        );
        let mut Applied = match &Cache {
            Some(Cache) => Cache.Apply(&mut Request.Body, false, Sink).await?,
            None => None,
        };
        Sink.Emit("Extension.Model.Request", Request.Evidence.clone())
            .await?;
        let mut Retried = false;
        let Response = loop {
            let Response = RequestWithAuth(
                &self.Transport,
                Context,
                &Url,
                &Request,
                Some("x-goog-api-key"),
                InferenceWait(Streaming, &Request),
            )
            .await?;
            if Response.status().is_success() {
                break Response;
            }
            let Fault = crate::Transport::ResponseFailure(
                &Response,
                Self::Refusals,
                "Model.Http",
                "GenerateContent endpoint rejected the request",
            );
            let Some(Cache) = Cache.as_ref().filter(|_| Applied.is_some() && !Retried) else {
                return Err(Fault);
            };
            if !super::GeminiCache::Missing(Response).await {
                return Err(Fault);
            }
            Retried = true;
            super::GeminiCache::Emit(
                Sink,
                json!({"Action":"Lost","Name":Request.Body["cachedContent"]}),
            )
            .await?;
            Cache.Restore(&mut Request.Body);
            Applied = Cache.Apply(&mut Request.Body, true, Sink).await?;
        };
        let mut Parser = super::GeminiStream::Gemini::default();
        Parser.CacheStorage = Applied.and_then(|Applied| Applied.Storage);
        if Streaming {
            let mut Frames = Frames::New(Context, Response, MaxFrame);
            while let Some(Events) = Frames.Next().await? {
                for Event in Events {
                    Parser.Event(Event, Sink).await?;
                }
            }
            Frames.Finish()?;
        } else {
            Parser
                .Response(Wire::New(Context, Response).Text().await?, Sink)
                .await?;
        }
        let (Message, OutputTokens, Payload) = Parser.Finish()?;
        let Message = self
            .Responses
            .Capture(Context, Message, Self::Format, &Payload)
            .await?;
        Ok(ModelOutput {
            Message,
            OutputTokens,
        }
        .into())
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        let Url = format!("{}/models", Base(&Instance.Endpoint));
        let Key = self.Transport.Secret(Instance).await?;
        let mut Models = Vec::new();
        let mut Token: Option<String> = None;
        // The roster is paged: `nextPageToken` names the following page.
        for _ in 0..crate::Transport::ModelListPages {
            let mut Request = self
                .Transport
                .ClientFor(&Url)
                .get(&Url)
                .query(&[("pageSize", "1000")])
                .timeout(crate::Transport::ProbeLimit);
            if let Some(Token) = &Token {
                Request = Request.query(&[("pageToken", Token)]);
            }
            if let Some(Key) = &Key {
                Request = Request.header("x-goog-api-key", SecretHeader(Key)?);
            }
            let Response = Request
                .send()
                .await
                .map_err(|_| Error("GenerateContent roster is unavailable"))?;
            if !Response.status().is_success() {
                return Err(crate::Transport::ResponseFailure(
                    &Response,
                    Self::Refusals,
                    "Model.Http",
                    "GenerateContent model probe failed",
                ));
            }
            let Value: Value =
                serde_json::from_slice(&crate::BoundedBody(Response, MaxFrame).await?)
                    .map_err(|_| Error("Invalid GenerateContent roster"))?;
            // A model is bound by its ID; the `models/` resource prefix is optional.
            Models.extend(
                Value["models"]
                    .as_array()
                    .ok_or_else(|| Error("Missing GenerateContent roster"))?
                    .iter()
                    .filter_map(|Model| Model["name"].as_str())
                    .map(|Name| Name.strip_prefix("models/").unwrap_or(Name).to_owned()),
            );
            Token = Value["nextPageToken"]
                .as_str()
                .filter(|Next| !Next.is_empty())
                .map(String::from);
            if Token.is_none() {
                break;
            }
        }
        Ok(json!({"Reachable":true,"Models":Models,"Driver":Self::Id,"CapabilitiesVerified":false}))
    }
}
