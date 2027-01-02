//! The live audio path between a voice connection and the capability call
//! that serves it. A provider realtime session runs inside one governed
//! capability call; its input names the link the connection registered here.
use crate::{Fault, Result};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// An in-memory JPEG from a single authorized observation. Never record
/// the payload in Debug output, a session transcript, or the gateway request.
pub struct Viewport {
    pub Jpeg: String,
    /// The model asked for it, to read what is small.
    pub Close: bool,
    pub Until: std::time::Instant,
}
impl std::fmt::Debug for Viewport {
    fn fmt(&self, F: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        F.write_str("Viewport")
    }
}

/// What the connection sends to the provider session.
#[derive(Debug)]
pub enum Inbound {
    /// Microphone audio: signed 16-bit little-endian mono PCM at the input rate.
    Audio(Vec<u8>),
    Image(Viewport),
    /// How much of a turn's reply audio the client has played.
    Played {
        Turn: u64,
        Milliseconds: u64,
    },
    /// The answer to a call. A quiet one asks for no spoken reply.
    Returned {
        Id: String,
        Name: String,
        Output: serde_json::Value,
        Quiet: bool,
    },
    /// Something the speech model should say when the conversation pauses.
    Told(String),
}

/// What the provider session sends to the connection.
#[derive(Debug, Clone, PartialEq)]
pub enum Outbound {
    Speaking(bool),
    /// A finished or partial transcript of what the user said.
    Heard {
        Turn: u64,
        Text: String,
    },
    /// Reply text as it streams.
    Reply {
        Turn: u64,
        Text: String,
    },
    /// Reply audio: signed 16-bit little-endian mono PCM at `Rate`.
    Audio {
        Turn: u64,
        Rate: u32,
        Pcm: Vec<u8>,
    },
    /// The user spoke over the reply after hearing `HeardMilliseconds` of it.
    Interrupted {
        Turn: u64,
        HeardMilliseconds: u64,
    },
    /// A turn ended: what the user said and what the reply said, up to where
    /// the user heard it when `Interrupted`.
    TurnEnded {
        Turn: u64,
        User: String,
        Assistant: String,
        Interrupted: bool,
    },
    /// The speech model calls one of the functions its session declared.
    Called {
        Id: String,
        Name: String,
        Arguments: serde_json::Value,
    },
}

/// The two ends a provider driver takes over for one connection.
pub struct Link {
    pub Inbound: mpsc::Receiver<Inbound>,
    pub Outbound: mpsc::Sender<Outbound>,
}

/// Links registered by open voice connections and not yet taken by a driver.
#[derive(Default)]
pub struct Links(Mutex<HashMap<String, Link>>);

impl Links {
    /// Registers `Link` under a new name, which the capability input carries.
    pub fn Register(&self, Link: Link) -> Result<String> {
        let Name = uuid::Uuid::new_v4().simple().to_string();
        self.0
            .lock()
            .map_err(|_| Fault::New("Voice.Link", "Voice links are unavailable"))?
            .insert(Name.clone(), Link);
        Ok(Name)
    }
    /// Takes the link once; a second call or an unknown name fails.
    pub fn Take(&self, Name: &str) -> Result<Link> {
        self.0
            .lock()
            .map_err(|_| Fault::New("Voice.Link", "Voice links are unavailable"))?
            .remove(Name)
            .ok_or_else(|| Fault::New("Voice.Link", "The voice connection is not open"))
    }
    /// Drops a link no driver took, when its connection fails before the call starts.
    pub fn Forget(&self, Name: &str) {
        if let Ok(mut Open) = self.0.lock() {
            Open.remove(Name);
        }
    }
}

/// The links of one Host, shared by the voice service and the realtime drivers.
pub type SharedLinks = Arc<Links>;
