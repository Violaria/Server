//! Images that Read returns. The tool sends the bytes; the Host keeps them as
//! an artifact of the Session and the model receives the image itself when
//! its binding reads images.
use crate::{Fault, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

/// The largest image Read returns.
pub const MaxBytes: u64 = 5 * 1024 * 1024;

/// The media type of an image a model can view, by its leading bytes.
pub fn MediaType(Head: &[u8]) -> Option<&'static str> {
    if Head.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if Head.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some("image/jpeg")
    } else if Head.len() >= 12 && &Head[..4] == b"RIFF" && &Head[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

/// The result of Read for an image, as the device and the Host return it.
pub fn Content(Path: &str, MediaType: &str, Bytes: &[u8]) -> Result<Value> {
    if Bytes.len() as u64 > MaxBytes {
        return Err(Fault::New("File.Limit", "Image exceeds 5 MiB"));
    }
    Ok(json!({
        "Path": Path,
        "MediaType": MediaType,
        "Size": Bytes.len().to_string(),
        "Image": STANDARD.encode(Bytes),
    }))
}

/// The bytes and media type of an image result, when the content is one.
pub fn Decode(Content: &Value) -> Option<(String, Vec<u8>)> {
    let Declared = Content["MediaType"].as_str()?;
    let Bytes = STANDARD.decode(Content["Image"].as_str()?).ok()?;
    (MediaType(&Bytes)? == Declared && Bytes.len() as u64 <= MaxBytes)
        .then(|| (Declared.to_owned(), Bytes))
}
