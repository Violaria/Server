//! Private local transport. Each JSON line is bounded, and sequence numbers
//! belong to a stream, separately from durable tool call identifiers.
use crate::{DeviceFault, PhoneReport, ToolCall, ToolResult};
use serde::{Deserialize, Serialize};

pub const MaxFrame: u64 = 8 * 1024 * 1024;
pub const Capacity: usize = 32;
pub const HeartbeatSeconds: u64 = 10;
pub const TimeoutSeconds: u64 = 30;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Request {
    Call(ToolCall),
    Recall(String),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Command {
    Dispatch { Sequence: u64, Request: Request },
    Cancel { Sequence: u64 },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answer {
    pub Result: Option<ToolResult>,
    pub Fault: Option<DeviceFault>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Event {
    Inventory {
        Node: String,
        Reports: Vec<PhoneReport>,
    },
    Reply {
        Sequence: u64,
        Answer: Answer,
    },
}

pub fn Encode(Data: &impl Serialize) -> std::io::Result<Vec<u8>> {
    let mut Frame = serde_json::to_vec(Data)?;
    Frame.push(b'\n');
    if Frame.len() as u64 > MaxFrame {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    Ok(Frame)
}

pub fn Decode<T: serde::de::DeserializeOwned>(Frame: &[u8]) -> std::io::Result<T> {
    if Frame.last() != Some(&b'\n') || Frame.len() as u64 > MaxFrame {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    Ok(serde_json::from_slice(Frame)?)
}
