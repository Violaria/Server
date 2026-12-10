//! GenerateContent keeps parts and thought signatures in their native form.
use super::*;
use crate::{
    Parameters::{ParameterLayer, ParameterPlan},
    Recipes::{FieldConstraint, OutputBudget},
};
use ArmillaryCore::ModelControls::ControlValues;
use ArmillaryCore::{ModelOutcome, ModelOutput, ToolSpec, Native::NativeResponses};
use ArmillaryProtocol::{Message, ModelBinding};
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub struct GeminiDriver {
    pub transport: Arc<HttpTransport>,
    pub responses: Arc<NativeResponses>,
}
fn base(endpoint: &str) -> String {
    let trimmed = endpoint.trim_end_matches('/');
    if trimmed.ends_with("/v1beta") || trimmed.ends_with("/v1") {
        trimmed.into()
    } else {
        format!("{trimmed}/v1beta")
    }
}
fn endpoint(instance: &BackendInstance, binding: &ModelBinding) -> Result<String> {
    // A model may be bound with or without the `models/` resource prefix.
    let name = binding
        .providerModel
        .strip_prefix("models/")
        .unwrap_or(&binding.providerModel);
    if name.is_empty()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
        || name == "."
        || name == ".."
    {
        return Err(Fault::new(
            "model.identity",
            "GenerateContent requires a model ID, not an arbitrary URL path",
        ));
    }
    let action = if instance.parameters["stream"] == false {
        "generateContent"
    } else {
        "streamGenerateContent"
    };
    Ok(format!(
        "{}/models/{name}:{action}{}",
        base(&instance.endpoint),
        if action == "streamGenerateContent" {
            "?alt=sse"
        } else {
            ""
        }
    ))
}
fn assemble(parameterPlan: ParameterPlan) -> Result<ParameterLayer> {
    let mut used = BTreeSet::new();
    let mut safety = vec![];
    for (key, value) in &parameterPlan.adapterParameters {
        if let Some(category) = key.strip_prefix("safety_") {
            let threshold = match value.as_str() {
                Some("off") => "OFF",
                Some("none") => "BLOCK_NONE",
                Some("only_high") => "BLOCK_ONLY_HIGH",
                Some("medium_and_above") => "BLOCK_MEDIUM_AND_ABOVE",
                Some("low_and_above") => "BLOCK_LOW_AND_ABOVE",
                _ => {
                    return Err(Fault::new(
                        "model.parameter",
                        "Unknown safety form value; use native JSON for new provider values",
                    ));
                }
            };
            safety.push(json!({"category":format!("HARM_CATEGORY_{}",category.to_ascii_uppercase()),"threshold":threshold}));
            used.insert(key.clone());
        }
    }
    let fields = if safety.is_empty() {
        json!({})
    } else {
        json!({"safetySettings":safety})
    };
    parameterPlan.finish(&used, fields, vec![])
}
fn validate(context: &InferenceContext<'_>, messages: &[Message]) -> Result<()> {
    for message in messages {
        ArmillaryCore::Native::validateReplay(context, message, GeminiDriver::FORMAT)?;
        if !["user", "assistant", "tool"].contains(&message.role.as_str()) {
            return Err(error("Unsupported GenerateContent history role"));
        }
        for block in &message.blocks {
            let allowed = match block.kind.as_str() {
                "artifact" => message.role == "user",
                "nativeTool" => message.role == "assistant",
                _ => true,
            };
            if !allowed {
                return Err(error("Unsupported GenerateContent history block"));
            }
        }
    }
    Ok(())
}
/// The grant name of a built-in tool declaration such as `{"googleSearch":{}}`.
fn builtInTool(tool: &Value) -> Option<String> {
    let fields = tool.as_object().filter(|fields| fields.len() == 1)?;
    let (name, settings) = fields.iter().next()?;
    (ProviderTools::known("Gemini", name) && settings.is_object()).then(|| name.clone())
}
/// Gemini refuses audio and PDFs in a request that declares code execution
/// ("The mime type: application/pdf is not supported for code execution"), so
/// such a request leaves that tool out.
fn withoutCodeExecution(body: &mut Value) {
    let Some(tools) = body["tools"].as_array_mut() else {
        return;
    };
    tools.retain(|tool| tool.get("codeExecution").is_none());
    let hosted = tools
        .iter()
        .any(|tool| tool.get("functionDeclarations").is_none());
    let functions = tools
        .iter()
        .any(|tool| tool.get("functionDeclarations").is_some());
    if !(hosted && functions)
        && let Some(config) = body["toolConfig"].as_object_mut()
    {
        config.remove("includeServerSideToolInvocations");
        if config.is_empty() {
            body.as_object_mut()
                .expect("request object")
                .remove("toolConfig");
        }
    }
    if body["tools"].as_array().is_some_and(Vec::is_empty) {
        body.as_object_mut()
            .expect("request object")
            .remove("tools");
    }
}
#[async_trait]
impl NativeApi for GeminiDriver {
    fn outputSchema(&self, schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        Some(vec![
            (
                "/generationConfig/responseMimeType",
                json!("application/json"),
            ),
            ("/generationConfig/responseJsonSchema", schema.clone()),
        ])
    }
    const ID: &'static str = "Gemini";
    const FAMILY: &'static str = "gemini";
    /// Implicit caching keeps a prefix for minutes.
    const PROMPT_CACHE_SECONDS: Option<u64> = Some(300);
    const IMPLEMENTATION_DIGEST: &'static str =
        "16686183c00fce21acf03a81fd2fc348a54224b5d07f9f891726ef685dece6b6";
    const FORMAT: &'static str = "gemini.generateContent";
    const PROTOCOL: &'static str = "generateContent";
    /// Gemini API "Troubleshooting guide", backend error codes: 403
    /// PERMISSION_DENIED, 404 NOT_FOUND, 429 RESOURCE_EXHAUSTED and 503
    /// UNAVAILABLE (the service is overloaded). Each rejects the request before
    /// generation, so a route may try its next candidate.
    const REFUSALS: &'static [u16] = &[403, 404, 429, 503];
    const MEDIA: &'static [&'static str] = &["imageInput", "documentInput", "audioInput"];
    const PROFILES: &'static [&'static str] = &[HostedTools::PROFILE];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn responses(&self) -> &NativeResponses {
        &self.responses
    }
    /// The stream mode selects the endpoint, so it is an instance parameter here.
    fn manifest(&self) -> DriverManifest {
        let mut manifest = manifest(
            Self::ID,
            Self::FAMILY,
            Self::PROTOCOL,
            Self::VERSION,
            Self::METERS,
            Self::PROFILES,
            Self::MEDIA,
        );
        manifest
            .instanceParametersSchema
            .as_mut()
            .expect("native schema")["properties"]["stream"] = json!({"type":"boolean"});
        manifest.promptCacheSeconds = Self::PROMPT_CACHE_SECONDS;
        manifest
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        let mut index = instance.clone();
        if let Some(value) = index
            .parameters
            .as_object_mut()
            .and_then(|object| object.remove("stream"))
            && !value.is_boolean()
        {
            return Err(Fault::new("instance.parameters", "stream must be boolean"));
        }
        validateInstance(&self.transport, &index, Self::ID, Self::METERS)
    }
    fn namedTools(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
    ) -> Result<Vec<String>> {
        let recipe = crate::Recipes::resolve(&self.manifest(), instance, binding, None, assemble)?;
        Ok(
            recipe.parameters["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect(),
        )
    }
    fn prepare(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
        controls: Option<&ControlValues>,
        tools: &[ToolSpec],
        remaining: u64,
        context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        self.validateInstance(instance)?;
        endpoint(instance, binding)?;
        let mut recipe =
            crate::Recipes::resolve(&self.manifest(), instance, binding, controls, assemble)?;
        let hosted = HostedTools::declarations(
            &mut recipe.parameters,
            binding,
            controls,
            context,
            Self::ID,
            builtInTool,
        )?;
        for name in [
            "model",
            "contents",
            "systemInstruction",
            "tools",
            "stream",
            "cachedContent",
        ] {
            if recipe.parameters.get(name).is_some() {
                return Err(Fault::new(
                    "model.parameterOwned",
                    "GenerateContent context, identity and transport belong to Runtime",
                )
                .param("path", name));
            }
        }
        if recipe.query.iter().any(|query| query.name == "alt") {
            return Err(Fault::new(
                "model.requestQuery",
                "GenerateContent transport owns the alt query option",
            ));
        }
        let generation = &recipe.parameters["generationConfig"];
        if generation
            .get("candidateCount")
            .is_some_and(|value| value != 1)
            || generation
                .get("responseModalities")
                .is_some_and(|value| value != &json!(["TEXT"]))
        {
            return Err(Fault::new(
                "model.profileUnsupported",
                "GenerateContent candidates or media require another profile",
            ));
        }
        let config = &recipe.parameters["toolConfig"]["functionCallingConfig"];
        if config["streamFunctionCallArguments"] == true {
            return Err(Fault::new(
                "model.profileUnsupported",
                "Partial function arguments require another GenerateContent profile",
            ));
        }
        if let Some(names) = config.get("allowedFunctionNames")
            && !names.as_array().is_some_and(|names| {
                names.iter().all(|value| {
                    value
                        .as_str()
                        .is_some_and(|name| tools.iter().any(|tool| tool.name == name))
                })
            })
        {
            return Err(Fault::new(
                "model.toolAuthority",
                "GenerateContent tool choice is outside supplied tools",
            ));
        }
        let mut owned = json!({"contents":[]});
        let mut declarations = vec![];
        if !tools.is_empty() {
            declarations.push(json!({"functionDeclarations":tools.iter().map(|tool|json!({"name":tool.name,"description":tool.description,"parametersJsonSchema":tool.inputSchema})).collect::<Vec<_>>()}));
        }
        // Built-in tools next to function calling report their calls as parts.
        if !hosted.is_empty() && !declarations.is_empty() {
            recipe.parameters["toolConfig"]["includeServerSideToolInvocations"] = json!(true);
        }
        declarations.extend(hosted);
        if !declarations.is_empty() {
            owned["tools"] = json!(declarations);
        }
        let schema = schemaConstraints(self, context)?;
        let constraints: Vec<_> = schema
            .iter()
            .map(|(pointer, value)| FieldConstraint {
                pointer,
                value: value.clone(),
            })
            .collect();
        recipe.finish(
            owned,
            &constraints,
            OutputBudget {
                pointer: "/generationConfig/maxOutputTokens",
                maximum: binding.maxOutputTokens,
                remaining,
            },
        )
    }
    fn validateHistory(&self, context: &InferenceContext<'_>, messages: &[Message]) -> Result<()> {
        validate(context, messages)
    }
    async fn encode(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        request: &mut EffectiveRequest,
    ) -> Result<()> {
        let media =
            Media::Media::load(context, &self.responses, messages, Self::MEDIA, true).await?;
        let mut items = vec![];
        let mut calls = BTreeMap::<String, (String, Option<String>)>::new();
        for entry in History::prefix(context)? {
            if entry["role"] == "system" {
                request.body["systemInstruction"] = json!({"parts":[{"text":entry["content"]}]});
            } else {
                items.push(json!({"role":"user","parts":[{"text":entry["content"]}]}));
            }
        }
        for message in messages {
            if let Some(payload) = self
                .responses
                .replay(context, message, Self::FORMAT)
                .await?
            {
                let content = &payload.continuation["content"];
                if content["role"] != "model" || !content["parts"].is_array() {
                    return Err(error("GenerateContent continuation is missing model parts"));
                }
                for call in payload.continuation["toolCalls"]
                    .as_array()
                    .ok_or_else(|| error("GenerateContent continuation call mapping missing"))?
                {
                    let id = call["callId"]
                        .as_str()
                        .ok_or_else(|| error("Invalid continuation call ID"))?;
                    let name = call["name"]
                        .as_str()
                        .ok_or_else(|| error("Invalid continuation function name"))?;
                    calls.insert(
                        id.into(),
                        (name.into(), call["nativeId"].as_str().map(str::to_owned)),
                    );
                }
                items.push(content.clone());
                continue;
            }
            let (mut attached, mut parts) = (vec![], vec![]);
            for block in &message.blocks {
                match block.kind.as_str() {
                    "artifact" => {
                        let reference = block
                            .artifact
                            .as_ref()
                            .ok_or_else(|| error("Missing artifact"))?;
                        match media.base64(reference) {
                            Some(data) => attached.push(
                                json!({"inlineData":{"mimeType":reference.mediaType,"data":data}}),
                            ),
                            None => parts.push(json!({"text":Media::descriptor(reference)})),
                        }
                    }
                    "nativeTool" => {
                        let activity = block
                            .nativeTool
                            .as_ref()
                            .ok_or_else(|| error("Missing provider tool activity"))?;
                        parts.push(json!({"text":Media::activityText(activity)}));
                    }
                    "text" => parts.push(
                        json!({"text":block.text.as_deref().ok_or_else(||error("Missing text"))?}),
                    ),
                    "reasoning" => {}
                    "toolCall" => {
                        let call = block
                            .toolCall
                            .as_ref()
                            .ok_or_else(|| error("Missing function call"))?;
                        calls.insert(call.id.clone(), (call.name.clone(), None));
                        parts
                            .push(json!({"functionCall":{"name":call.name,"args":call.arguments}}));
                    }
                    "toolResult" => {
                        let result = block
                            .toolResult
                            .as_ref()
                            .ok_or_else(|| error("Missing function result"))?;
                        let (name, id) = calls
                            .get(&result.callId)
                            .filter(|(name, _)| name == &result.name)
                            .ok_or_else(|| {
                                error("Function result has no matching GenerateContent call")
                            })?;
                        let body = if result.content.is_object() {
                            result.content.clone()
                        } else {
                            json!({"output":result.content})
                        };
                        let mut part = json!({"functionResponse":{"name":name,"response":if result.isError{json!({"error":body})}else{body}}});
                        if let Some(id) = id {
                            part["functionResponse"]["id"] = json!(id);
                        }
                        let images = media.toolImages(&result.artifacts);
                        if !images.is_empty() {
                            part["functionResponse"]["parts"] = json!(images.into_iter().map(|reference| json!({"inlineData":{"mimeType":reference.mediaType,"displayName":reference.id,"data":media.base64(reference).expect("loaded image")}})).collect::<Vec<_>>());
                        }
                        parts.push(part);
                    }
                    _ => return Err(error("Unsupported GenerateContent history block")),
                }
            }
            attached.extend(parts);
            let parts = attached;
            if !parts.is_empty() {
                items.push(
                    json!({"role":if message.role=="assistant"{"model"}else{"user"},"parts":parts}),
                );
            }
        }
        if items.iter().any(|item| {
            item["parts"].as_array().is_some_and(|parts| {
                parts.iter().any(|part| {
                    part["inlineData"]["mimeType"]
                        .as_str()
                        .is_some_and(|kind| kind.starts_with("audio/") || kind == "application/pdf")
                })
            })
        }) {
            withoutCodeExecution(&mut request.body);
        }
        request.body["contents"] = json!(items);
        Ok(())
    }
    /// `countTokens` with the whole GenerateContent request, so the system instruction and
    /// tools are counted too.
    async fn measure(
        &self,
        context: &InferenceContext<'_>,
        request: &EffectiveRequest,
    ) -> Result<ArmillaryProtocol::ContextMeasurement> {
        endpoint(context.instance, context.binding)?;
        let name = context
            .binding
            .providerModel
            .strip_prefix("models/")
            .unwrap_or(&context.binding.providerModel);
        let mut inner = request.body.clone();
        inner["model"] = json!(format!("models/{name}"));
        let url = format!(
            "{}/models/{name}:countTokens",
            base(&context.instance.endpoint)
        );
        let count = providerCount(
            &self.transport,
            context,
            &url,
            request,
            json!({ "generateContentRequest": inner }),
            Some("x-goog-api-key"),
            "/totalTokens",
        )
        .await;
        counted(context, request, count)
    }
    async fn send(
        &self,
        context: &InferenceContext<'_>,
        request: EffectiveRequest,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        sink.emit("extension.model.request", request.evidence.clone())
            .await?;
        let url = endpoint(context.instance, context.binding)?;
        let streaming = context.instance.parameters["stream"] != false;
        let response = requestWithAuth(
            &self.transport,
            context,
            &url,
            &request,
            Some("x-goog-api-key"),
            inferenceWait(streaming, &request),
        )
        .await?;
        if !response.status().is_success() {
            return Err(crate::Transport::responseFailure(
                &response,
                Self::REFUSALS,
                "model.http",
                "GenerateContent endpoint rejected the request",
            ));
        }
        let mut parser = super::GeminiStream::Gemini::default();
        if streaming {
            let mut frames = Frames::new(context, response, MAX_FRAME);
            while let Some(events) = frames.next().await? {
                for event in events {
                    parser.event(event, sink).await?;
                }
            }
            frames.finish()?;
        } else {
            parser
                .response(Wire::new(context, response).text().await?, sink)
                .await?;
        }
        let (message, outputTokens, payload) = parser.finish()?;
        let message = self
            .responses
            .capture(context, message, Self::FORMAT, &payload)
            .await?;
        Ok(ModelOutput {
            message,
            outputTokens,
        }
        .into())
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        let url = format!("{}/models", base(&instance.endpoint));
        let key = self.transport.secret(instance).await?;
        let mut models = Vec::new();
        let mut token: Option<String> = None;
        // The roster is paged: `nextPageToken` names the following page.
        for _ in 0..crate::Transport::MODEL_LIST_PAGES {
            let mut request = self
                .transport
                .clientFor(&url)
                .get(&url)
                .query(&[("pageSize", "1000")])
                .timeout(crate::Transport::PROBE_LIMIT);
            if let Some(token) = &token {
                request = request.query(&[("pageToken", token)]);
            }
            if let Some(key) = &key {
                request = request.header("x-goog-api-key", secretHeader(key)?);
            }
            let response = request
                .send()
                .await
                .map_err(|_| error("GenerateContent roster is unavailable"))?;
            if !response.status().is_success() {
                return Err(crate::Transport::responseFailure(
                    &response,
                    Self::REFUSALS,
                    "model.http",
                    "GenerateContent model probe failed",
                ));
            }
            let value: Value =
                serde_json::from_slice(&crate::boundedBody(response, MAX_FRAME).await?)
                    .map_err(|_| error("Invalid GenerateContent roster"))?;
            // A model is bound by its ID; the `models/` resource prefix is optional.
            models.extend(
                value["models"]
                    .as_array()
                    .ok_or_else(|| error("Missing GenerateContent roster"))?
                    .iter()
                    .filter_map(|model| model["name"].as_str())
                    .map(|name| name.strip_prefix("models/").unwrap_or(name).to_owned()),
            );
            token = value["nextPageToken"]
                .as_str()
                .filter(|next| !next.is_empty())
                .map(String::from);
            if token.is_none() {
                break;
            }
        }
        Ok(json!({"reachable":true,"models":models,"driver":Self::ID,"capabilitiesVerified":false}))
    }
}
