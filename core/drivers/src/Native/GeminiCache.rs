//! Gemini cached content: the system instruction, tools and tool configuration
//! of one Session's requests to one binding, kept at the provider and named by
//! later requests in their place. Each Session and binding has one. A request
//! whose held fields differ goes in full and discards it, so the next request
//! with those fields creates theirs; the Host deletes it with the Session.
use super::*;
use ArmillaryServerPorts::CachedContents::{CachedContent, CachedContents};
use ArmillaryServerPorts::InferenceOwnership::InferenceOwner;
use ArmillaryServerPorts::NativeTools::ModelToolMode;
use reqwest::{Method, StatusCode};

/// Lifetime of a cached content when the instance states none.
pub(super) const DefaultTtlSeconds: u64 = 3_600;
/// The fields a cached content holds; a request naming it sends none of them.
const HeldFields: [&str; 3] = ["systemInstruction", "tools", "toolConfig"];
/// A cached content that expires within this margin is replaced, not named.
const ExpiryMarginMs: u64 = 60_000;
/// The longest wait for one cache call to the provider.
const CallLimit: Duration = Duration::from_secs(30);
/// What a cache call may answer with.
const CallBytes: usize = 64 * 1024;

/// The cached-content lifetime an instance asks for, or `None` when it keeps none.
pub(super) fn TtlSeconds(Parameters: &Value) -> Option<u64> {
    if Parameters["CachedContent"] != true {
        return None;
    }
    match Parameters["CachedContentTtlSeconds"].as_u64() {
        Some(Seconds) => Some(Seconds),
        None => Some(DefaultTtlSeconds),
    }
}

/// Checks and removes the cached-content parameters of an instance.
pub(super) fn TakeParameters(Parameters: &mut serde_json::Map<String, Value>) -> Result<()> {
    if let Some(Value) = Parameters.remove("CachedContent")
        && !Value.is_boolean()
    {
        return Err(Fault::New(
            "Instance.Parameters",
            "CachedContent must be boolean",
        ));
    }
    if let Some(Value) = Parameters.remove("CachedContentTtlSeconds")
        && !Value
            .as_u64()
            .is_some_and(|Seconds| crate::Limits::CachedContentTtlSeconds.contains(&Seconds))
    {
        return Err(Fault::New(
            "Instance.Parameters",
            format!(
                "CachedContentTtlSeconds must be an integer from {} to {}",
                crate::Limits::CachedContentTtlSeconds.start(),
                crate::Limits::CachedContentTtlSeconds.end()
            ),
        ));
    }
    Ok(())
}

/// The schema of the cached-content parameters.
pub(super) fn ParameterSchemas() -> [(&'static str, Value); 2] {
    [
        ("CachedContent", json!({"type":"boolean","default":false})),
        (
            "CachedContentTtlSeconds",
            json!({"type":"integer","default":DefaultTtlSeconds,"minimum":crate::Limits::CachedContentTtlSeconds.start(),"maximum":crate::Limits::CachedContentTtlSeconds.end()}),
        ),
    ]
}

fn NowMs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |Elapsed| Elapsed.as_millis() as u64)
}

/// A provider resource name this driver may put into a URL.
fn ValidName(Name: &str) -> bool {
    Name.strip_prefix("cachedContents/").is_some_and(|Id| {
        !Id.is_empty()
            && Id
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || b"-_".contains(&Byte))
    })
}

/// How a cache call ended.
enum Answer {
    Done(Value),
    /// The provider has no such cached content.
    Missing,
    /// The provider refused to create it from this content.
    Refused,
    Failed,
}

/// One cache call: `method` on `url` with the instance's key and the binding's
/// request options, bounded in time and cancelled with the inference.
async fn Call(
    Transport: &HttpTransport,
    Instance: &BackendInstance,
    Options: Option<&EffectiveRequest>,
    Cancel: Option<&tokio_util::sync::CancellationToken>,
    Method: Method,
    Url: &str,
    Body: Option<&Value>,
) -> Result<Answer> {
    let mut Builder = Transport.ClientFor(Url).request(Method, Url);
    if let Some(Body) = Body {
        Builder = Builder.json(Body);
    }
    if let Some(Secret) = Transport.Secret(Instance).await? {
        Builder = Builder.header("x-goog-api-key", SecretHeader(&Secret)?);
    }
    let mut Request = Builder
        .build()
        .map_err(|_| Error("Cannot encode cached content request"))?;
    if let Some(Options) = Options {
        Request = Transport.ApplyModelOptions(Request, Options).await?;
    }
    let Sent = tokio::time::timeout(CallLimit, Transport.ClientFor(Url).execute(Request));
    let Response = match Cancel {
        Some(Cancel) => tokio::select! {
            biased;
            _ = Cancel.cancelled() => return Err(Fault::Cancelled()),
            Response = Sent => Response,
        },
        None => Sent.await,
    };
    let Ok(Ok(Response)) = Response else {
        return Ok(Answer::Failed);
    };
    let Status = Response.status();
    if Status == StatusCode::NOT_FOUND || Status == StatusCode::FORBIDDEN {
        return Ok(Answer::Missing);
    }
    if Status == StatusCode::BAD_REQUEST {
        return Ok(Answer::Refused);
    }
    if !Status.is_success() {
        return Ok(Answer::Failed);
    }
    let Ok(Bytes) = crate::BoundedBody(Response, CallBytes).await else {
        return Ok(Answer::Failed);
    };
    // A deletion may answer with an empty body.
    if Bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(Answer::Done(json!({})));
    }
    Ok(match serde_json::from_slice(&Bytes) {
        Ok(Answer) => Answer::Done(Answer),
        Err(_) => Answer::Failed,
    })
}

/// Deletes a cached content at the provider. A cached content the provider no
/// longer has counts as deleted.
pub async fn DeleteCachedContent(
    Transport: &HttpTransport,
    Instance: &BackendInstance,
    Name: &str,
) -> Result<()> {
    if !ValidName(Name) {
        return Err(Error("Invalid cached content name"));
    }
    let Url = format!("{}/{Name}", super::Gemini::Base(&Instance.Endpoint));
    match Call(Transport, Instance, None, None, Method::DELETE, &Url, None).await? {
        Answer::Done(_) | Answer::Missing => Ok(()),
        Answer::Refused | Answer::Failed => Err(Fault::New(
            "Model.CachedContent",
            "The provider did not delete the cached content",
        )),
    }
}

/// The cached content a request names, and the token-hours of storage it adds.
pub(super) struct Applied {
    pub Storage: Option<(u64, u64)>,
}

/// The cached content of one request: its Session and binding, and the
/// digest of what the request would hold in it.
pub(super) struct Cache<'a> {
    Contents: &'a dyn CachedContents,
    Transport: &'a HttpTransport,
    Context: &'a InferenceContext<'a>,
    Options: EffectiveRequest,
    Session: String,
    Binding: String,
    Model: String,
    Held: serde_json::Map<String, Value>,
    Digest: String,
    TtlSeconds: u64,
}

impl<'a> Cache<'a> {
    /// The cache of a Session's own request on an instance that keeps cached
    /// contents, when the request has a system instruction or tools.
    pub fn Open(
        Contents: Option<&'a dyn CachedContents>,
        Transport: &'a HttpTransport,
        Context: &'a InferenceContext<'a>,
        Request: &EffectiveRequest,
    ) -> Option<Self> {
        let TtlSeconds = TtlSeconds(&Context.Instance.Parameters)?;
        let Contents = Contents?;
        let InferenceOwner::Session(Session) = Context.Owner else {
            return None;
        };
        // Summaries and selectors send other system text; they would replace it.
        if Context.ModelTools != ModelToolMode::Authorized {
            return None;
        }
        let Held = Fields(&Request.Body, &HeldFields);
        if !Held.contains_key("systemInstruction") && !Held.contains_key("tools") {
            return None;
        }
        let Model = &Context.Binding.ProviderModel;
        let Model = match Model.starts_with("models/") {
            true => Model.clone(),
            false => format!("models/{Model}"),
        };
        let Digest = ArmillaryServerPorts::StableJson::Digest(&json!({"model":Model,"held":Held}));
        Some(Self {
            Contents,
            Transport,
            Context,
            Options: EffectiveRequest {
                Body: Value::Null,
                Headers: Request.Headers.clone(),
                Query: Request.Query.clone(),
                Betas: Request.Betas.clone(),
                Evidence: Value::Null,
                Sources: Default::default(),
            },
            Session: Session.SessionId.clone(),
            Binding: format!("{}@{}", Context.Binding.Id, Context.Binding.Revision),
            Model,
            Held,
            Digest,
            TtlSeconds,
        })
    }

    async fn Call(&self, Method: Method, Url: &str, Body: Option<&Value>) -> Result<Answer> {
        Call(
            self.Transport,
            self.Context.Instance,
            Some(&self.Options),
            Some(&self.Context.Control.Cancel),
            Method,
            Url,
            Body,
        )
        .await
    }

    fn Url(&self, Path: &str) -> String {
        format!(
            "{}/{Path}",
            super::Gemini::Base(&self.Context.Instance.Endpoint)
        )
    }

    fn Record(&self, Name: Option<String>, Tokens: u64, ExpiresAtMs: u64) -> CachedContent {
        CachedContent {
            SessionId: self.Session.clone(),
            Binding: self.Binding.clone(),
            Instance: ArmillaryProtocol::VersionRef {
                Id: self.Context.Instance.Id.clone(),
                Revision: self.Context.Instance.Revision,
            },
            Digest: self.Digest.clone(),
            Name,
            Tokens,
            TtlSeconds: self.TtlSeconds,
            ExpiresAtMs,
        }
    }

    /// The expiry a provider reports, else one lifetime from `now`.
    fn Expiry(&self, Answer: &Value, Now: u64) -> u64 {
        let Reported = Answer["expireTime"]
            .as_str()
            .and_then(|Time| chrono::DateTime::parse_from_rfc3339(Time).ok())
            .and_then(|Time| u64::try_from(Time.timestamp_millis()).ok());
        match Reported {
            Some(Expiry) => Expiry,
            // The provider sets the expiry one lifetime after the call.
            None => Now + self.TtlSeconds * 1000,
        }
    }

    /// Writes `name` into `body` in place of the fields it holds.
    fn Name(&self, Body: &mut Value, Name: &str) {
        let Fields = Body.as_object_mut().expect("request object");
        for Field in HeldFields {
            Fields.remove(Field);
        }
        Fields.insert("cachedContent".into(), json!(Name));
    }

    /// Puts back the fields a named cached content held.
    pub fn Restore(&self, Body: &mut Value) {
        let Fields = Body.as_object_mut().expect("request object");
        Fields.remove("cachedContent");
        for (Key, Value) in &self.Held {
            Fields.insert(Key.clone(), Value.clone());
        }
    }

    /// Names the Session's cached content in `body` when it holds what the
    /// request would send, extending or creating it as needed. `None` leaves
    /// the request in full. With `renew`, the recorded content is gone at the
    /// provider and another one is created.
    pub async fn Apply(
        &self,
        Body: &mut Value,
        Renew: bool,
        Sink: &dyn EventSink,
    ) -> Result<Option<Applied>> {
        let Now = NowMs();
        let Recorded = self
            .Contents
            .CachedContent(&self.Session, &self.Binding)
            .await?;
        if let Some(Recorded) = Recorded {
            // A request with other fields goes in full, and the next one with
            // the same fields creates their cached content.
            if Recorded.Digest != self.Digest {
                if let Some(Name) = &Recorded.Name {
                    // A failed deletion leaves the cached content to expire by its lifetime.
                    let Deleted = DeleteCachedContent(self.Transport, self.Context.Instance, Name)
                        .await
                        .is_ok();
                    Emit(
                        Sink,
                        json!({"Action":"Discarded","Name":Name,"Deleted":Deleted}),
                    )
                    .await?;
                }
                self.Contents
                    .ForgetCachedContent(&self.Session, &self.Binding)
                    .await?;
                return Ok(None);
            }
            match &Recorded.Name {
                // The content is below the model's minimum.
                None => return Ok(None),
                Some(Name) if !Renew && Recorded.ExpiresAtMs > Now + ExpiryMarginMs => {
                    if Recorded.ExpiresAtMs - Now >= self.TtlSeconds * 1000 / 4 {
                        self.Name(Body, Name);
                        return Ok(Some(Applied { Storage: None }));
                    }
                    if let Some(Applied) = self.Extend(Name, &Recorded, Now, Sink).await? {
                        self.Name(Body, Name);
                        return Ok(Some(Applied));
                    }
                }
                _ => {}
            }
        }
        self.Create(Body, Now, Sink).await
    }

    /// Extends a cached content near its expiry. `None` when the provider no
    /// longer has it, so another one is created.
    async fn Extend(
        &self,
        Name: &str,
        Recorded: &CachedContent,
        Now: u64,
        Sink: &dyn EventSink,
    ) -> Result<Option<Applied>> {
        if !ValidName(Name) {
            return Ok(None);
        }
        let Ttl = json!({"ttl":format!("{}s",self.TtlSeconds)});
        let Url = format!("{}?updateMask=ttl", self.Url(Name));
        match self.Call(Method::PATCH, &Url, Some(&Ttl)).await? {
            Answer::Done(Answer) => {
                let Record = self.Record(
                    Some(Name.into()),
                    Recorded.Tokens,
                    self.Expiry(&Answer, Now),
                );
                self.Contents.RecordCachedContent(&Record).await?;
                Emit(Sink, json!({"Action":"Extended","Name":Name})).await?;
                Ok(Some(Applied {
                    Storage: Some((Recorded.Tokens, self.TtlSeconds)),
                }))
            }
            Answer::Missing => Ok(None),
            // It is still valid for the margin; a later request extends it.
            Answer::Refused | Answer::Failed => {
                Emit(Sink, json!({"Action":"ExtensionFailed","Name":Name})).await?;
                Ok(Some(Applied { Storage: None }))
            }
        }
    }

    async fn Create(
        &self,
        Body: &mut Value,
        Now: u64,
        Sink: &dyn EventSink,
    ) -> Result<Option<Applied>> {
        let mut Content = json!({"model":self.Model,"ttl":format!("{}s",self.TtlSeconds)});
        for (Key, Value) in &self.Held {
            Content[Key] = Value.clone();
        }
        let Answer = self
            .Call(Method::POST, &self.Url("cachedContents"), Some(&Content))
            .await?;
        let Answer = match Answer {
            Answer::Done(Answer) => Answer,
            // Below the model's minimum: requests with this digest go in full.
            Answer::Refused => {
                self.Contents
                    .RecordCachedContent(&self.Record(None, 0, Now))
                    .await?;
                Emit(Sink, json!({"Action":"BelowMinimum"})).await?;
                return Ok(None);
            }
            // The request goes in full; the next one tries again.
            Answer::Missing | Answer::Failed => Value::Null,
        };
        let (Some(Name), Some(Tokens)) = (
            Answer["name"].as_str().filter(|Name| ValidName(Name)),
            Answer["usageMetadata"]["totalTokenCount"].as_u64(),
        ) else {
            self.Contents
                .ForgetCachedContent(&self.Session, &self.Binding)
                .await?;
            Emit(Sink, json!({"Action":"CreationFailed"})).await?;
            return Ok(None);
        };
        self.Contents
            .RecordCachedContent(&self.Record(Some(Name.into()), Tokens, self.Expiry(&Answer, Now)))
            .await?;
        Emit(
            Sink,
            json!({"Action":"Created","Name":Name,"Tokens":Tokens}),
        )
        .await?;
        self.Name(Body, Name);
        Ok(Some(Applied {
            Storage: Some((Tokens, self.TtlSeconds)),
        }))
    }
}

/// Records what happened to a Session's cached content in the inference's events.
pub(super) async fn Emit(Sink: &dyn EventSink, Change: Value) -> Result<()> {
    Sink.Emit("Extension.Model.CachedContent", Change).await
}

/// Whether a refused request named a cached content the provider no longer has.
pub(super) async fn Missing(Response: reqwest::Response) -> bool {
    match Response.status() {
        StatusCode::NOT_FOUND | StatusCode::FORBIDDEN => true,
        StatusCode::BAD_REQUEST => {
            crate::BoundedBody(Response, CallBytes)
                .await
                .is_ok_and(|Bytes| {
                    String::from_utf8_lossy(&Bytes)
                        .to_ascii_lowercase()
                        .contains("cachedcontent")
                })
        }
        _ => false,
    }
}
