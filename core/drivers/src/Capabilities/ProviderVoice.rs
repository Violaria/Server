//! Provider realtime voice. One provider session serves one voice connection
//! for the whole capability call: microphone audio from the connection's link
//! goes to the provider, and the provider's transcripts and reply audio come
//! back to it. Turns end on the provider's own voice activity detection.
use super::*;
use ArmillaryProtocol::{
    GatewayUsage, LimitVoiceInputSampleRate, LimitVoiceTurnTextBytes, RealtimeInput,
};
use ArmillaryServerPorts::Gateway::Ledger::{CostBound, QuotaBound};
use ArmillaryServerPorts::Realtime::{Inbound, Link, Outbound, SharedLinks, Viewport};
use ArmillaryServerPorts::SessionContext;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use std::collections::VecDeque;
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest, http::HeaderValue};

mod Calls;
use Calls::{Call, Declared, Requested};

const Capability: &str = "Audio.Realtime";
const Connect: Duration = Duration::from_secs(30);
/// Audio tokens either provider counts for one second of speech, with a margin.
const AudioTokensPerSecond: u64 = 40;
/// Text the session carries besides audio: instructions and transcripts.
const TextTokens: u64 = 16_384;
/// The session ends this long before the binding's deadline so its usage settles.
const Closing: Duration = Duration::from_secs(5);

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

fn Failure(Message: &str) -> Fault {
    Fault::New("Capability.Unavailable", "Realtime provider is unavailable")
        .Param("Detail", Message.chars().take(300).collect::<String>())
}

/// Opens a WebSocket to a provider over TLS with the ring provider, which
/// keeps the process-wide crypto provider unset.
pub(crate) async fn Dial(
    Request: tokio_tungstenite::tungstenite::handshake::client::Request,
) -> Result<Socket> {
    use tokio_rustls::rustls;
    let Tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| Failure("TLS unavailable"))?
    .with_root_certificates(rustls::RootCertStore::from_iter(
        webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
    ))
    .with_no_client_auth();
    let Socket = tokio_tungstenite::connect_async_tls_with_config(
        Request,
        None,
        false,
        Some(tokio_tungstenite::Connector::Rustls(Tls.into())),
    );
    let (Socket, _) = tokio::time::timeout(Connect, Socket)
        .await
        .map_err(|_| Failure("connection timed out"))?
        .map_err(|Error| match Error {
            tokio_tungstenite::tungstenite::Error::Http(Response)
                if [401, 403, 429].contains(&Response.status().as_u16()) =>
            {
                Fault::New(
                    "Capability.Refused",
                    "Realtime provider refused the request",
                )
                .Param("Status", u64::from(Response.status().as_u16()))
            }
            Error => Failure(&Error.to_string()),
        })?;
    Ok(Socket)
}

/// Which provider protocol a session speaks.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Provider {
    OpenAi,
    Gemini,
}

impl Provider {
    fn Id(self) -> &'static str {
        match self {
            Provider::OpenAi => "OpenAI-Realtime",
            Provider::Gemini => "Gemini-Live",
        }
    }
    fn Family(self) -> &'static str {
        match self {
            Provider::OpenAi => "OpenAI",
            Provider::Gemini => "Gemini",
        }
    }
    /// The sample rate of audio the provider accepts and returns.
    fn Rates(self) -> (u32, u32) {
        match self {
            Provider::OpenAi => (24_000, 24_000),
            Provider::Gemini => (16_000, 24_000),
        }
    }
    fn Image(self, Picture: &Viewport, Time: &str) -> Result<Value> {
        let Jpeg = &Picture.Jpeg;
        match self {
            // This provider reads every picture at about 900 by 500 pixels, so
            // the text of a whole screen needs enlarged parts.
            Self::OpenAi => {
                let Parts = if Picture.Close {
                    super::ScreenImage::Corners(Jpeg)?
                } else {
                    vec![]
                };
                let Enlarged = if Picture.Close {
                    ". After the whole screen come its enlarged top left, top right, bottom left and bottom right"
                } else {
                    ""
                };
                let mut Content = vec![
                    json!({"type":"input_text","text":format!("The screen on {Time}{Enlarged}.")}),
                ];
                Content.extend(std::iter::once(Jpeg).chain(&Parts).map(|Jpeg| {
                    json!({"type":"input_image","image_url":format!("data:image/jpeg;base64,{Jpeg}")})
                }));
                Ok(json!({"type":"conversation.item.create",
                    "item":{"type":"message","role":"user","content":Content}}))
            }
            // A frame read at a low resolution loses the text on a screen.
            Self::Gemini => Ok(json!({"realtimeInput":{
                "mediaResolution":{"level":"MEDIA_RESOLUTION_HIGH"},
                "video":{"mimeType":"image/jpeg","data":Jpeg}}})),
        }
    }
    fn ImageInterval(self) -> Duration {
        match self {
            Self::OpenAi => Duration::from_millis(200),
            Self::Gemini => Duration::from_secs(1),
        }
    }
    fn DefaultVoice(self) -> &'static str {
        match self {
            Provider::OpenAi => "marin",
            Provider::Gemini => "Kore",
        }
    }
}

/// The WebSocket address of an instance's realtime endpoint.
pub fn Address(Provider: Provider, Endpoint: &str, Model: &str) -> Result<String> {
    if Model.is_empty()
        || !Model
            .bytes()
            .all(|B| B.is_ascii_alphanumeric() || b"-_./".contains(&B))
    {
        return Err(Fault::New("Model.Identity", "Invalid realtime model ID"));
    }
    let Secure = |Url: &str| -> Result<String> {
        if let Some(Rest) = Url.strip_prefix("https://") {
            Ok(format!("wss://{Rest}"))
        } else if let Some(Rest) = Url.strip_prefix("http://") {
            Ok(format!("ws://{Rest}"))
        } else {
            Err(Fault::New(
                "Instance.Endpoint",
                "A realtime session needs an HTTP endpoint",
            ))
        }
    };
    match Provider {
        Provider::OpenAi => Ok(format!(
            "{}?model={Model}",
            Secure(&crate::ApiUrl(Endpoint, "realtime"))?
        )),
        Provider::Gemini => {
            let Origin = Secure(Endpoint.trim_end_matches('/'))?;
            let Scheme = Origin.find("://").map_or(0, |At| At + 3);
            let Host = Origin[Scheme..]
                .find('/')
                .map_or(Origin.as_str(), |At| &Origin[..Scheme + At]);
            Ok(format!(
                "{Host}/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
            ))
        }
    }
}

/// The messages that open a session.
pub fn Setup(Provider: Provider, Model: &str, Input: &RealtimeInput) -> Value {
    let Voice = match &Input.Voice {
        Some(Voice) => Voice.as_str(),
        None => Provider.DefaultVoice(),
    };
    match Provider {
        Provider::OpenAi => {
            let mut Session = json!({
                "type":"realtime",
                "output_modalities":["audio"],
                "audio":{
                    "input":{
                        "format":{"type":"audio/pcm","rate":Provider.Rates().0},
                        "transcription":{"model":"gpt-transcribe"},
                        "turn_detection":{"type":"server_vad","create_response":true,"interrupt_response":true}
                    },
                    "output":{"format":{"type":"audio/pcm","rate":Provider.Rates().1},"voice":Voice}
                }
            });
            if let Some(Instructions) = &Input.Instructions {
                Session["instructions"] = json!(Instructions);
            }
            if let Some(Tools) = &Input.Tools {
                Session["tools"] = Declared(Provider, Tools);
                Session["tool_choice"] = json!("auto");
            }
            json!({"type":"session.update","session":Session})
        }
        Provider::Gemini => {
            let Model = if Model.starts_with("models/") {
                Model.to_owned()
            } else {
                format!("models/{Model}")
            };
            let mut Setup = json!({
                "model":Model,
                "generationConfig":{
                    "responseModalities":["AUDIO"],
                    "speechConfig":{"voiceConfig":{"prebuiltVoiceConfig":{"voiceName":Voice}}}
                },
                "inputAudioTranscription":{},
                "outputAudioTranscription":{},
                // Without it a session that was sent pictures ends after two minutes.
                "contextWindowCompression":{"slidingWindow":{}}
            });
            if let Some(Instructions) = &Input.Instructions {
                Setup["systemInstruction"] = json!({"parts":[{"text":Instructions}]});
            }
            if let Some(Tools) = &Input.Tools {
                Setup["tools"] = Declared(Provider, Tools);
            }
            json!({"setup":Setup})
        }
    }
}

/// One provider message, reduced to what the connection and the ledger need.
#[derive(Debug, PartialEq)]
pub enum Event {
    SpeechStarted,
    SpeechStopped,
    /// The user's speech as text: the whole utterance, or a piece of it.
    Heard(String),
    /// An OpenAI transcription that failed; the turn records no user text.
    Unheard,
    /// The reply item OpenAI truncates on interruption.
    ReplyItem(String),
    ReplyText(String),
    ReplyAudio(Vec<u8>),
    Interrupted,
    /// OpenAI began a reply.
    Answering,
    /// The model calls functions; its reply goes on once they are answered.
    Called(Vec<Call>),
    /// The provider's usage so far in the reply.
    Usage(Value),
    /// The reply ended, with its usage when the message carries it.
    Done(Value),
    Failed(String),
    Ignored,
}

/// Reads one provider message.
pub fn Read(Provider: Provider, Text: &str) -> Result<Vec<Event>> {
    let Message: Value = serde_json::from_str(Text)
        .map_err(|_| InvalidOutput("Realtime provider sent invalid JSON"))?;
    let Audio = |Data: &Value| {
        Data.as_str()
            .and_then(|Data| STANDARD.decode(Data).ok())
            .map(Event::ReplyAudio)
            .ok_or_else(|| InvalidOutput("Realtime provider sent undecodable audio"))
    };
    let Text = |Value: &Value| Value.as_str().map(str::to_owned);
    Ok(match Provider {
        Provider::OpenAi => vec![match Message["type"].as_str() {
            Some("input_audio_buffer.speech_started") => Event::SpeechStarted,
            Some("input_audio_buffer.speech_stopped") => Event::SpeechStopped,
            Some("conversation.item.input_audio_transcription.completed") => {
                Event::Heard(Text(&Message["transcript"]).ok_or_else(|| {
                    InvalidOutput("Realtime provider sent a transcript without text")
                })?)
            }
            Some("conversation.item.input_audio_transcription.failed") => Event::Unheard,
            Some("response.output_item.added") => match Text(&Message["item"]["id"]) {
                Some(Id) if Message["item"]["role"] == "assistant" => Event::ReplyItem(Id),
                _ => Event::Ignored,
            },
            Some("response.output_audio_transcript.delta") => {
                Text(&Message["delta"]).map_or(Event::Ignored, Event::ReplyText)
            }
            Some("response.output_audio.delta") => Audio(&Message["delta"])?,
            Some("response.created") => Event::Answering,
            Some("response.done") => {
                let Done = Event::Done(Message["response"]["usage"].clone());
                let Calls = Requested(Provider, &Message);
                return Ok(if Calls.is_empty() {
                    vec![Done]
                } else {
                    vec![Event::Called(Calls), Done]
                });
            }
            // The user spoke just before a requested reply; theirs comes instead.
            Some("error")
                if crate::OptionalText(&Message["error"]["code"])
                    == "conversation_already_has_active_response" =>
            {
                Event::Ignored
            }
            // Cancelling or truncating a reply that already ended is harmless.
            Some("error")
                if crate::OptionalText(&Message["error"]["code"])
                    == "response_cancel_not_active"
                    || crate::OptionalText(&Message["error"]["message"]).contains("truncat") =>
            {
                Event::Ignored
            }
            Some("error") => {
                Event::Failed(crate::OptionalText(&Message["error"]["message"]).into())
            }
            _ => Event::Ignored,
        }],
        Provider::Gemini => {
            if Message.get("goAway").is_some() {
                return Ok(vec![Event::Failed(
                    "the provider is closing the session".into(),
                )]);
            }
            let Content = &Message["serverContent"];
            let mut Events = vec![];
            if let Some(Heard) = Text(&Content["inputTranscription"]["text"]) {
                Events.push(Event::Heard(Heard));
            }
            if Content["interrupted"] == true {
                Events.push(Event::Interrupted);
            }
            for Part in Content["modelTurn"]["parts"]
                .as_array()
                .into_iter()
                .flatten()
            {
                if Part["inlineData"]["mimeType"]
                    .as_str()
                    .is_some_and(|Type| Type.starts_with("audio/pcm"))
                {
                    Events.push(Audio(&Part["inlineData"]["data"])?);
                }
            }
            if let Some(Reply) = Text(&Content["outputTranscription"]["text"]) {
                Events.push(Event::ReplyText(Reply));
            }
            let Calls = Requested(Provider, &Message);
            if !Calls.is_empty() {
                Events.push(Event::Called(Calls));
            }
            if let Some(Usage) = Message.get("usageMetadata") {
                Events.push(Event::Usage(Usage.clone()));
            }
            if Content["turnComplete"] == true {
                Events.push(Event::Done(Value::Null));
            }
            Events
        }
    })
}

/// Sums two usage documents field by field; lists of per-modality counts are
/// summed by modality.
pub fn Sum(Total: &mut Value, Part: &Value) {
    match (Total, Part) {
        (Value::Object(Total), Value::Object(Part)) => {
            for (Key, Value) in Part {
                Sum(Total.entry(Key.clone()).or_insert(Value::Null), Value);
            }
        }
        (Value::Array(Total), Value::Array(Part)) => {
            for Item in Part {
                match Total
                    .iter_mut()
                    .find(|Existing| Existing["modality"] == Item["modality"])
                {
                    Some(Existing) => Sum(Existing, Item),
                    None => Total.push(Item.clone()),
                }
            }
        }
        (Total @ Value::Number(_), Value::Number(Part)) => {
            if let (Some(A), Some(B)) = (Total.as_u64(), Part.as_u64()) {
                *Total = json!(A.saturating_add(B));
            }
        }
        (Total @ Value::Null, Part) => *Total = Part.clone(),
        _ => {}
    }
}

/// Reply audio the client may still be about to play when it reports.
const PlaybackLag: u64 = 300;

/// One exchange: what the user said and the reply, until the user has heard
/// the reply or interrupted it.
#[derive(Default)]
pub(crate) struct Turn {
    Number: u64,
    User: String,
    /// Whether the user's words are known.
    Transcribed: bool,
    Reply: String,
    Item: Option<String>,
    /// Milliseconds of reply audio sent and played.
    Sent: u64,
    Played: u64,
    /// Whether the provider finished the reply.
    Done: bool,
    Interrupted: bool,
    /// Whether the client reported playback after the interruption.
    Stopped: bool,
}

impl Turn {
    /// The reply as far as the user heard it.
    pub(crate) fn Heard(&self) -> String {
        if !self.Interrupted || self.Sent == 0 {
            return self.Reply.clone();
        }
        let Characters = self.Reply.chars().count() as u64;
        let Kept = Characters * self.Played.min(self.Sent) / self.Sent;
        self.Reply.chars().take(Kept as usize).collect()
    }
    fn Playing(&self) -> bool {
        !self.Interrupted && self.Sent > self.Played + PlaybackLag
    }
    fn Finished(&self) -> bool {
        self.Done
            && self.Transcribed
            && if self.Interrupted {
                self.Stopped
            } else {
                !self.Playing()
            }
    }
}

fn Bounded(Text: &mut String, More: &str) {
    if Text.len() + More.len() <= LimitVoiceTurnTextBytes as usize {
        Text.push_str(More);
    }
}

/// Linear resampling of signed 16-bit mono PCM.
pub fn Resample(Pcm: &[u8], From: u32, To: u32) -> Vec<u8> {
    if From == To {
        return Pcm.to_vec();
    }
    let Samples: Vec<i16> = Pcm
        .as_chunks::<2>()
        .0
        .iter()
        .map(|Pair| i16::from_le_bytes([Pair[0], Pair[1]]))
        .collect();
    let Last = match Samples.len().checked_sub(1) {
        Some(Last) => Last,
        None => return vec![],
    };
    let Count = (Samples.len() as u64 * u64::from(To) / u64::from(From)) as usize;
    let mut Out = Vec::with_capacity(Count * 2);
    for Index in 0..Count {
        let Position = Index as f64 * f64::from(From) / f64::from(To);
        let Left = (Position.floor() as usize).min(Last);
        let Right = (Left + 1).min(Last);
        let Weight = Position - Left as f64;
        let Value = f64::from(Samples[Left]) * (1.0 - Weight) + f64::from(Samples[Right]) * Weight;
        Out.extend_from_slice(&(Value.round() as i16).to_le_bytes());
    }
    Out
}

struct Session<'a> {
    Provider: Provider,
    Socket: Socket,
    Outbound: &'a tokio::sync::mpsc::Sender<Outbound>,
    Turns: VecDeque<Turn>,
    Next: u64,
    /// Usage summed over finished replies, and the current reply's latest report.
    Usage: Value,
    Pending: Value,
    Ended: u64,
    InputBytes: u64,
    LastImage: Option<Instant>,
    /// A picture Gemini asked for, and its time. It goes with the answer to that
    /// call: a frame of the video stream counts only once the user speaks again.
    Asked: Option<(Viewport, String)>,
    OutputBytes: u64,
    /// Calls not answered yet, and whether an answer so far asks for speech.
    Calls: usize,
    Speak: bool,
    /// Whether OpenAI is replying, and whether the user is heard speaking.
    Responding: bool,
    Hearing: bool,
    /// What waits for a pause to be said.
    Waiting: Vec<String>,
}

impl Session<'_> {
    async fn Send(&mut self, Message: Value) -> Result<()> {
        self.Socket
            .send(Message::Text(Message.to_string().into()))
            .await
            .map_err(|Error| Failure(&Error.to_string()))
    }
    async fn Tell(&self, Event: Outbound) {
        // A closed connection ends the session through its inbound side.
        if self.Outbound.send(Event).await.is_err() {
            eprintln!("Realtime voice connection closed");
        }
    }
    /// The turn the provider is answering, opened on first use.
    fn Current(&mut self) -> &mut Turn {
        if self.Turns.back().is_none_or(|Turn| Turn.Done) {
            self.Next += 1;
            self.Turns.push_back(Turn {
                Number: self.Next,
                ..Default::default()
            });
        }
        self.Turns.back_mut().expect("opened turn")
    }
    /// The oldest turn still waiting for the user's words.
    fn Untranscribed(&mut self) -> &mut Turn {
        match self.Turns.iter().position(|Turn| !Turn.Transcribed) {
            Some(Index) => &mut self.Turns[Index],
            None => self.Current(),
        }
    }
    /// Stops the reply the client is playing, when there is one.
    async fn Interrupt(&mut self) -> Result<()> {
        let Some(Turn) = self.Turns.iter_mut().rev().find(|Turn| Turn.Playing()) else {
            return Ok(());
        };
        Turn.Interrupted = true;
        let (Number, Played, Item) = (Turn.Number, Turn.Played, Turn.Item.clone());
        self.Tell(Outbound::Interrupted {
            Turn: Number,
            HeardMilliseconds: Played,
        })
        .await;
        if let (Provider::OpenAi, Some(Item)) = (self.Provider, Item) {
            self.Send(json!({"type":"conversation.item.truncate","item_id":Item,"content_index":0,"audio_end_ms":Played}))
                .await?;
        }
        Ok(())
    }
    /// Reports and drops the finished turns at the front; at the end of the
    /// session, every turn with a reply or words.
    async fn Settle(&mut self, Ending: bool) {
        while let Some(Turn) = self.Turns.front() {
            if !Turn.Finished() && !Ending {
                break;
            }
            let Turn = self.Turns.pop_front().expect("front turn");
            if Turn.User.is_empty() && Turn.Reply.is_empty() {
                continue;
            }
            self.Ended += 1;
            self.Tell(Outbound::TurnEnded {
                Turn: Turn.Number,
                User: Turn.User.clone(),
                Assistant: Turn.Heard(),
                Interrupted: Turn.Interrupted,
            })
            .await;
        }
    }
    async fn Handle(&mut self, Event: Event) -> Result<()> {
        match Event {
            Event::Ignored => {}
            Event::Answering => self.Responding = true,
            Event::Called(Calls) => self.Called(Calls).await,
            Event::SpeechStarted => {
                self.Hearing = true;
                self.Interrupt().await?;
                self.Tell(Outbound::Speaking(true)).await;
            }
            Event::SpeechStopped => {
                self.Hearing = false;
                self.Tell(Outbound::Speaking(false)).await;
            }
            Event::Heard(Text) => {
                let Whole = self.Provider == Provider::OpenAi;
                let Turn = self.Untranscribed();
                Bounded(&mut Turn.User, &Text);
                // OpenAI sends the whole utterance once; Gemini streams it until the reply ends.
                Turn.Transcribed |= Whole;
                let (Number, User) = (Turn.Number, Turn.User.clone());
                self.Tell(Outbound::Heard {
                    Turn: Number,
                    Text: User,
                })
                .await;
                self.Settle(false).await;
            }
            Event::Unheard => {
                self.Untranscribed().Transcribed = true;
                self.Settle(false).await;
            }
            Event::ReplyItem(Id) => self.Current().Item = Some(Id),
            Event::ReplyText(Text) => {
                let Turn = self.Current();
                Bounded(&mut Turn.Reply, &Text);
                let Number = Turn.Number;
                self.Tell(Outbound::Reply { Turn: Number, Text }).await;
            }
            Event::ReplyAudio(Pcm) => {
                let Rate = self.Provider.Rates().1;
                self.OutputBytes += Pcm.len() as u64;
                let Turn = self.Current();
                Turn.Sent += Pcm.len() as u64 * 1000 / u64::from(Rate * 2);
                let Number = Turn.Number;
                // A client playing a newer reply has stopped every interrupted one.
                for Earlier in &mut self.Turns {
                    if Earlier.Number < Number && Earlier.Interrupted {
                        Earlier.Stopped = true;
                    }
                }
                self.Tell(Outbound::Audio {
                    Turn: Number,
                    Rate,
                    Pcm,
                })
                .await;
            }
            Event::Interrupted => self.Interrupt().await?,
            Event::Usage(Usage) => self.Pending = Usage,
            Event::Done(Usage) => {
                let Usage = if Usage.is_null() {
                    std::mem::take(&mut self.Pending)
                } else {
                    Usage
                };
                Sum(&mut self.Usage, &Usage);
                self.Pending = Value::Null;
                self.Responding = false;
                let Gemini = self.Provider == Provider::Gemini;
                // A reply that called functions goes on after their answers.
                let Paused = !Gemini && self.Calls > 0;
                let Turn = self.Current();
                Turn.Done = !Paused;
                Turn.Transcribed |= Gemini;
                self.Settle(false).await;
                self.Flush().await?;
            }
            Event::Failed(Message) => {
                return Err(
                    Fault::New("Capability.Http", "Realtime provider ended the session")
                        .Param("Detail", Message.chars().take(300).collect::<String>()),
                );
            }
        }
        Ok(())
    }
    async fn Listen(&mut self, Inbound: Inbound) -> Result<()> {
        match Inbound {
            Inbound::Image(Picture) => {
                let Now = Instant::now();
                // One the model asked for is never left out as too soon.
                if Now >= Picture.Until
                    || !Picture.Close
                        && self.LastImage.is_some_and(|At| {
                            Now.duration_since(At) < self.Provider.ImageInterval()
                        })
                {
                    return Ok(());
                }
                let Time = chrono::Local::now()
                    .format("%-d %B %Y, %H:%M:%S")
                    .to_string();
                if Picture.Close && self.Provider == Provider::Gemini {
                    self.Asked = Some((Picture, Time));
                    return Ok(());
                }
                self.LastImage = Some(Now);
                self.Send(self.Provider.Image(&Picture, &Time)?).await
            }
            Inbound::Audio(Pcm) => {
                self.InputBytes += Pcm.len() as u64;
                let Rate = self.Provider.Rates().0;
                let Pcm = Resample(&Pcm, LimitVoiceInputSampleRate as u32, Rate);
                let Data = STANDARD.encode(&Pcm);
                let Message = match self.Provider {
                    Provider::OpenAi => json!({"type":"input_audio_buffer.append","audio":Data}),
                    Provider::Gemini => {
                        json!({"realtimeInput":{"audio":{"data":Data,"mimeType":format!("audio/pcm;rate={Rate}")}}})
                    }
                };
                self.Send(Message).await
            }
            Inbound::Returned {
                Id,
                Name,
                Output,
                Quiet,
            } => self.Return(&Id, &Name, &Output, Quiet).await,
            Inbound::Told(Text) => {
                self.Waiting.push(Text);
                self.Flush().await
            }
            Inbound::Played { Turn, Milliseconds } => {
                if let Some(Open) = self.Turns.iter_mut().find(|Open| Open.Number == Turn) {
                    Open.Played = Open.Played.max(Milliseconds.min(Open.Sent));
                    Open.Stopped |= Open.Interrupted;
                }
                self.Settle(false).await;
                Ok(())
            }
        }
    }
}

pub struct RealtimeVoice {
    pub Provider: Provider,
    pub Transport: Arc<HttpTransport>,
    pub Links: SharedLinks,
}

impl RealtimeVoice {
    fn Parse(Input: &Value) -> Result<RealtimeInput> {
        serde_json::from_value(Input.clone())
            .map_err(|_| InvalidInput("Invalid realtime voice input"))
    }
    async fn Open(&self, Resolved: &ResolvedCapability, Input: &RealtimeInput) -> Result<Socket> {
        let Model = Resolved.Binding.Model.as_deref().expect("validated model");
        let mut Request = Address(self.Provider, &Resolved.Instance.Endpoint, Model)?
            .into_client_request()
            .map_err(|_| Fault::New("Instance.Endpoint", "Invalid realtime endpoint"))?;
        if let Some(Secret) = self.Transport.Secret(&Resolved.Instance).await? {
            let (Name, Value) = match self.Provider {
                Provider::OpenAi => ("Authorization", format!("Bearer {Secret}")),
                Provider::Gemini => ("x-goog-api-key", Secret.to_string()),
            };
            let Value = HeaderValue::from_str(&Value)
                .map_err(|_| Fault::New("Secret.Invalid", "Credential is not a valid header"))?;
            Request.headers_mut().insert(Name, Value);
        }
        let mut Socket = Dial(Request).await?;
        Socket
            .send(Message::Text(
                Setup(self.Provider, Model, Input).to_string().into(),
            ))
            .await
            .map_err(|Error| Failure(&Error.to_string()))?;
        Ok(Socket)
    }
    async fn Serve(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        let Request = Self::Parse(Input)?;
        let Link {
            Inbound: mut Incoming,
            Outbound,
        } = self.Links.Take(&Request.Link)?;
        let Deadline = Instant::now()
            + Duration::from_secs(Resolved.Binding.TimeoutSeconds).saturating_sub(Closing);
        let mut Session = Session {
            Provider: self.Provider,
            Socket: self.Open(Resolved, &Request).await?,
            Outbound: &Outbound,
            Turns: VecDeque::new(),
            Next: 0,
            Usage: Value::Null,
            Pending: Value::Null,
            Ended: 0,
            InputBytes: 0,
            LastImage: None,
            Asked: None,
            OutputBytes: 0,
            Calls: 0,
            Speak: false,
            Responding: false,
            Hearing: false,
            Waiting: vec![],
        };
        loop {
            tokio::select! {
                () = Context.Control.Cancel.cancelled() => return Err(Fault::Cancelled()),
                () = tokio::time::sleep_until(Deadline.into()) => break,
                Inbound = Incoming.recv() => match Inbound {
                    Some(Inbound) => Session.Listen(Inbound).await?,
                    None => break,
                },
                Message = Session.Socket.next() => match Message {
                    Some(Ok(Message::Text(Text))) => {
                        for Event in Read(self.Provider, Text.as_str())? {
                            Session.Handle(Event).await?;
                        }
                    }
                    // Gemini Live sends its JSON messages as binary frames.
                    Some(Ok(Message::Binary(Bytes))) => {
                        let Text = std::str::from_utf8(&Bytes)
                            .map_err(|_| Failure("provider message is not UTF-8"))?;
                        for Event in Read(self.Provider, Text)? {
                            Session.Handle(Event).await?;
                        }
                    }
                    Some(Ok(Message::Close(Some(Frame)))) => return Err(Failure(&Frame.reason)),
                    Some(Ok(Message::Close(None))) | None => return Err(Failure("connection closed")),
                    Some(Ok(_)) => {}
                    Some(Err(Error)) => return Err(Failure(&Error.to_string())),
                },
            }
        }
        // A reply cut off by the end of the session still counts its usage.
        let Pending = std::mem::take(&mut Session.Pending);
        Sum(&mut Session.Usage, &Pending);
        Session.Settle(true).await;
        if Session.Socket.close(None).await.is_err() {
            eprintln!("Realtime voice close failed");
        }
        let InputSeconds =
            Session.InputBytes as f64 / f64::from(LimitVoiceInputSampleRate as u32 * 2);
        let OutputSeconds = Session.OutputBytes as f64 / f64::from(self.Provider.Rates().1 * 2);
        let Usage = match &Session.Usage {
            Value::Null => json!({}),
            Usage => Usage.clone(),
        };
        Ok(CapabilityOutput {
            Summary: json!({"Turns":Session.Ended}),
            Data: json!({"Turns":Session.Ended,"InputSeconds":InputSeconds,"OutputSeconds":OutputSeconds}),
            Usage: json!({
                "Provider":self.Provider.Family(),
                "Usage":Usage,
                "InputSeconds":InputSeconds.ceil() as u64,
                "OutputSeconds":OutputSeconds.ceil() as u64
            }),
            Artifacts: vec![],
        })
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for RealtimeVoice {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            PromptCacheSeconds: None,
            NativeTools: None,
            Id: self.Provider.Id().into(),
            Version: "1.0.0".into(),
            Protocol: self.Provider.Id().into(),
            Family: Some(self.Provider.Family().into()),
            Capabilities: vec![Capability.into()],
            ModelRecipes: None,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
            RemoteCancellation: false,
        }
    }
    fn WatchInterval(&self) -> Option<Duration> {
        Some(match self.Provider {
            // Every picture stays in the conversation and counts again with
            // each reply.
            Provider::OpenAi => Duration::from_secs(5),
            Provider::Gemini => self.Provider.ImageInterval(),
        })
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:voice", self.Provider.Id()).as_bytes())
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != self.Provider.Id() {
            return Err(Fault::New(
                "Driver.Missing",
                "Instance selects a different driver",
            ));
        }
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        Ok(json!({"Ready":true}))
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        let Definition = &Resolved.Capability;
        if Definition.Id != Capability
            || Definition.Version != "1.0.0"
            || Definition.SideEffect != SideEffect::None
        {
            return Err(Fault::New(
                "Binding.Capability",
                "Binding requires Audio.Realtime 1.0.0",
            ));
        }
        if Resolved.Binding.Model.as_deref().is_none_or(str::is_empty) {
            return Err(Fault::New(
                "Binding.Model",
                "A realtime binding names its model",
            ));
        }
        Ok(())
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        Self::Parse(Input)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Driver":self.Provider.Id(),"Endpoint":Resolved.Instance.Endpoint,"Model":Resolved.Binding.Model,
            "Input":Input,"Parameters":Resolved.Binding.Parameters
        })))
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        crate::Usage::RealtimeVoice(Usage)
    }
    fn QuotaBounds(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Vec<QuotaBound>> {
        let Bound = self.CostBound(Resolved, Input)?.expect("realtime bound");
        Ok(super::GeminiMedia::Bounds(
            Bound.InputTokens,
            Bound.OutputTokens,
        ))
    }
    fn CostBound(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<Option<CostBound>> {
        Self::Parse(Input)?;
        let Seconds = Resolved.Binding.TimeoutSeconds;
        Ok(Some(CostBound {
            InputTokens: Seconds * AudioTokensPerSecond + TextTokens,
            OutputTokens: Seconds * AudioTokensPerSecond + TextTokens,
            Requests: std::collections::BTreeMap::from([
                ("AudioInputSeconds".into(), Seconds),
                ("AudioOutputSeconds".into(), Seconds),
            ]),
            ..Default::default()
        }))
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        _CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(Resolved)?;
        self.Serve(Context, Resolved, Input).await
    }
}

#[cfg(test)]
mod Tests {
    #[test]
    fn ImagesUseTheCurrentVoiceConnectionWithoutOpeningAResponse() {
        let Picture = |Jpeg: &str, Close| super::Viewport {
            Jpeg: Jpeg.into(),
            Close,
            Until: std::time::Instant::now(),
        };
        let First = super::Provider::OpenAi;
        let A = First
            .Image(&Picture("sample", false), "2 January 2027, 06:20:05")
            .unwrap();
        assert_eq!(A["type"], "conversation.item.create");
        let Content = &A["item"]["content"];
        assert_eq!(
            Content[0]["text"],
            "The screen on 2 January 2027, 06:20:05."
        );
        assert_eq!(Content[1]["type"], "input_image");
        assert_eq!(Content[1]["image_url"], "data:image/jpeg;base64,sample");
        assert_eq!(Content.as_array().unwrap().len(), 2);
        let mut Raw = Vec::new();
        image::codecs::jpeg::JpegEncoder::new(&mut Raw)
            .encode_image(&image::RgbImage::new(64, 32))
            .unwrap();
        let Whole = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &Raw);
        let Asked = First
            .Image(&Picture(&Whole, true), "2 January 2027, 06:20:05")
            .unwrap();
        assert_eq!(Asked["item"]["content"].as_array().unwrap().len(), 6);
        assert!(
            First
                .Image(&Picture("sample", true), "2 January 2027, 06:20:05")
                .is_err()
        );
        let Second = super::Provider::Gemini;
        let B = Second
            .Image(&Picture("sample", true), "2 January 2027, 06:20:05")
            .unwrap();
        assert_eq!(B["realtimeInput"]["video"]["data"], "sample");
        assert_eq!(B["realtimeInput"]["video"]["mimeType"], "image/jpeg");
        // An object here, unlike the plain name that `generationConfig` takes.
        assert_eq!(
            B["realtimeInput"]["mediaResolution"]["level"],
            "MEDIA_RESOLUTION_HIGH"
        );
        assert!(super::Provider::Gemini.ImageInterval() >= std::time::Duration::from_secs(1));
    }

    use super::*;

    #[test]
    fn AddressesFollowTheProvider() {
        assert_eq!(
            Address(
                Provider::OpenAi,
                "https://api.openai.com",
                "gpt-realtime-2.1"
            )
            .unwrap(),
            "wss://api.openai.com/v1/realtime?model=gpt-realtime-2.1"
        );
        assert_eq!(
            Address(
                Provider::Gemini,
                "https://generativelanguage.googleapis.com/v1beta",
                "gemini-4-live"
            )
            .unwrap(),
            "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
        );
        assert!(Address(Provider::OpenAi, "ftp://x", "m").is_err());
    }

    #[test]
    fn SetupCarriesVoiceAndInstructions() {
        let Input: RealtimeInput = serde_json::from_value(
            json!({"Link":"a".repeat(32),"Instructions":"Be brief","Voice":"cedar"}),
        )
        .unwrap();
        let OpenAi = Setup(Provider::OpenAi, "gpt-realtime-2.1", &Input);
        assert_eq!(OpenAi["session"]["audio"]["output"]["voice"], "cedar");
        assert_eq!(OpenAi["session"]["instructions"], "Be brief");
        let Gemini = Setup(Provider::Gemini, "gemini-4-live", &Input);
        assert_eq!(Gemini["setup"]["model"], "models/gemini-4-live");
        assert!(Gemini["setup"]["contextWindowCompression"]["slidingWindow"].is_object());
        assert_eq!(
            Gemini["setup"]["systemInstruction"]["parts"][0]["text"],
            "Be brief"
        );
    }

    #[test]
    fn ProviderMessagesBecomeEvents() {
        let Audio = STANDARD.encode([1u8, 0, 2, 0]);
        assert_eq!(
            Read(
                Provider::OpenAi,
                &json!({"type":"response.output_audio.delta","delta":Audio}).to_string()
            )
            .unwrap(),
            vec![Event::ReplyAudio(vec![1, 0, 2, 0])]
        );
        assert_eq!(
            Read(
                Provider::OpenAi,
                &json!({"type":"error","error":{"code":"response_cancel_not_active"}}).to_string()
            )
            .unwrap(),
            vec![Event::Ignored]
        );
        let Gemini = Read(
            Provider::Gemini,
            &json!({"serverContent":{"inputTranscription":{"text":"Hi"},"modelTurn":{"parts":[{"inlineData":{"mimeType":"audio/pcm;rate=24000","data":Audio}}]},"outputTranscription":{"text":"Hello"},"turnComplete":true},"usageMetadata":{"promptTokenCount":5}}).to_string(),
        )
        .unwrap();
        assert_eq!(
            Gemini,
            vec![
                Event::Heard("Hi".into()),
                Event::ReplyAudio(vec![1, 0, 2, 0]),
                Event::ReplyText("Hello".into()),
                Event::Usage(json!({"promptTokenCount":5})),
                Event::Done(Value::Null)
            ]
        );
    }

    #[test]
    fn UsageSumsByFieldAndModality() {
        let mut Total = Value::Null;
        Sum(
            &mut Total,
            &json!({"input_tokens":3,"input_token_details":{"audio_tokens":2},"promptTokensDetails":[{"modality":"AUDIO","tokenCount":4}]}),
        );
        Sum(
            &mut Total,
            &json!({"input_tokens":5,"input_token_details":{"audio_tokens":1},"promptTokensDetails":[{"modality":"AUDIO","tokenCount":6},{"modality":"TEXT","tokenCount":1}]}),
        );
        assert_eq!(Total["input_tokens"], 8);
        assert_eq!(Total["input_token_details"]["audio_tokens"], 3);
        assert_eq!(Total["promptTokensDetails"][0]["tokenCount"], 10);
        assert_eq!(Total["promptTokensDetails"][1]["modality"], "TEXT");
    }

    #[test]
    fn ResamplingKeepsDurationAndEnds() {
        let Pcm: Vec<u8> = [0i16, 300, 600, 900]
            .iter()
            .flat_map(|S| S.to_le_bytes())
            .collect();
        let Up = Resample(&Pcm, 16_000, 24_000);
        assert_eq!(Up.len(), 12);
        assert_eq!(i16::from_le_bytes([Up[0], Up[1]]), 0);
        assert_eq!(Resample(&Pcm, 16_000, 16_000), Pcm);
    }

    #[test]
    fn AnInterruptedReplyKeepsWhatWasHeard() {
        let Turn = Turn {
            Reply: "abcdefghij".into(),
            Sent: 1000,
            Played: 400,
            Interrupted: true,
            ..Default::default()
        };
        assert_eq!(Turn.Heard(), "abcd");
    }
}
