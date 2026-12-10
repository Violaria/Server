//! Shared admission of image and PCM WAV artifacts.
use armillaryCore::{Fault, Result};
use armillaryProtocol::{ArtifactRef, LIMIT_IMAGE_ATTACHMENT_DIMENSION};
use image::{GenericImageView, ImageFormat, ImageReader, Limits};
use serde_json::{Value, json};
use std::io::Cursor;

pub struct Media {
    pub contentType: &'static str,
    pub properties: Value,
}

/// Admits an imported attachment: an image or WAV as `inspect` does, or a PDF document.
pub fn inspectAttachment(bytes: &[u8]) -> Result<Media> {
    if bytes.starts_with(b"%PDF-") {
        let tail = &bytes[bytes.len().saturating_sub(1024)..];
        if !tail.windows(5).any(|window| window == b"%%EOF") {
            return Err(Fault::new(
                "attachment.invalid",
                "PDF has no end-of-file marker",
            ));
        }
        return Ok(Media {
            contentType: "application/pdf",
            properties: json!({}),
        });
    }
    inspect(bytes)
}

pub fn inspect(bytes: &[u8]) -> Result<Media> {
    if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE") {
        return inspectWave(bytes);
    }
    let format = image::guess_format(bytes).map_err(|_| unsupported())?;
    let contentType = match format {
        ImageFormat::Png => "image/png",
        ImageFormat::Jpeg => "image/jpeg",
        _ => return Err(unsupported()),
    };
    let mut reader = ImageReader::with_format(Cursor::new(bytes), format);
    let mut limits = Limits::default();
    limits.max_image_width = Some(LIMIT_IMAGE_ATTACHMENT_DIMENSION as u32);
    limits.max_image_height = Some(LIMIT_IMAGE_ATTACHMENT_DIMENSION as u32);
    limits.max_alloc = Some(160 * 1024 * 1024);
    reader.limits(limits);
    let image = reader.decode().map_err(|error| match error {
        image::ImageError::Limits(_) => {
            Fault::new("attachment.limit", "Image exceeds its decoded limits")
        }
        _ => Fault::new("attachment.invalid", "Image cannot be decoded"),
    })?;
    let (width, height) = image.dimensions();
    Ok(Media {
        contentType,
        properties: json!({"width":width,"height":height}),
    })
}

fn unsupported() -> Fault {
    Fault::new(
        "attachment.format",
        "Attachment must be PNG, JPEG, PDF or PCM WAV",
    )
}

#[derive(Clone, Copy)]
struct WaveFormat {
    channels: u64,
    sampleRate: u64,
    bits: u64,
    frameBytes: u64,
}

fn inspectWave(bytes: &[u8]) -> Result<Media> {
    let invalid = || {
        Fault::new(
            "attachment.invalid",
            "WAV has an invalid or unsupported PCM structure",
        )
    };
    let size = read32(bytes, 4).ok_or_else(invalid)? as usize;
    if size.checked_add(8) != Some(bytes.len()) {
        return Err(invalid());
    }
    let mut offset = 12;
    let mut format = None;
    let mut dataBytes = None;
    while offset < bytes.len() {
        let header = bytes.get(offset..offset + 8).ok_or_else(invalid)?;
        let size = read32(header, 4).ok_or_else(invalid)? as usize;
        let start = offset + 8;
        let end = start.checked_add(size).ok_or_else(invalid)?;
        let chunk = bytes.get(start..end).ok_or_else(invalid)?;
        match &header[..4] {
            b"fmt " if format.is_none() => format = Some(waveFormat(chunk).ok_or_else(invalid)?),
            b"data" if dataBytes.is_none() => dataBytes = Some(size as u64),
            b"fmt " | b"data" => return Err(invalid()),
            _ => {}
        }
        offset = end + size % 2;
        if offset > bytes.len() {
            return Err(invalid());
        }
    }
    let spec = format.ok_or_else(invalid)?;
    let size = dataBytes.ok_or_else(invalid)?;
    if size == 0 || size % spec.frameBytes != 0 {
        return Err(invalid());
    }
    let frames = size / spec.frameBytes;
    if frames > spec.sampleRate * 300 {
        return Err(Fault::new(
            "attachment.limit",
            "WAV exceeds the five-minute limit",
        ));
    }
    Ok(Media {
        contentType: "audio/wav",
        properties: json!({
            "sampleRate":spec.sampleRate,"channels":spec.channels,
            "bitsPerSample":spec.bits,"durationMs":frames*1000/spec.sampleRate
        }),
    })
}

fn waveFormat(bytes: &[u8]) -> Option<WaveFormat> {
    if read16(bytes, 0)? != 1 {
        return None;
    }
    let channels = u64::from(read16(bytes, 2)?);
    let sampleRate = u64::from(read32(bytes, 4)?);
    let bits = u64::from(read16(bytes, 14)?);
    let frameBytes = channels * bits / 8;
    if !matches!(channels, 1 | 2)
        || !(8000..=96000).contains(&sampleRate)
        || !matches!(bits, 8 | 16 | 24 | 32)
        || u64::from(read16(bytes, 12)?) != frameBytes
        || u64::from(read32(bytes, 8)?) != sampleRate * frameBytes
    {
        return None;
    }
    Some(WaveFormat {
        channels,
        sampleRate,
        bits,
        frameBytes,
    })
}

fn read16(bytes: &[u8], offset: usize) -> Option<u16> {
    Some(u16::from_le_bytes(
        bytes.get(offset..offset + 2)?.try_into().ok()?,
    ))
}

fn read32(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        bytes.get(offset..offset + 4)?.try_into().ok()?,
    ))
}

pub(crate) fn require(ref_: &ArtifactRef, types: &[&str]) -> Result<()> {
    if !types.contains(&ref_.mediaType.as_str())
        || !matches!(
            ref_.metadata["kind"].as_str(),
            Some("imageAttachment" | "audioAttachment" | "mediaResult")
        )
    {
        return Err(Fault::new(
            "capability.input",
            "Artifact is not a supported media input",
        ));
    }
    Ok(())
}

/// A mono or stereo PCM WAV of `pcm`, little-endian samples of `bits` bits.
pub fn wave(pcm: &[u8], sampleRate: u32, channels: u16, bits: u16) -> Vec<u8> {
    let frameBytes = channels * bits / 8;
    let mut bytes = Vec::with_capacity(44 + pcm.len());
    bytes.extend_from_slice(b"RIFF");
    bytes.extend_from_slice(&(36 + pcm.len() as u32).to_le_bytes());
    bytes.extend_from_slice(b"WAVEfmt ");
    bytes.extend_from_slice(&16u32.to_le_bytes());
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&channels.to_le_bytes());
    bytes.extend_from_slice(&sampleRate.to_le_bytes());
    bytes.extend_from_slice(&(sampleRate * u32::from(frameBytes)).to_le_bytes());
    bytes.extend_from_slice(&frameBytes.to_le_bytes());
    bytes.extend_from_slice(&bits.to_le_bytes());
    bytes.extend_from_slice(b"data");
    bytes.extend_from_slice(&(pcm.len() as u32).to_le_bytes());
    bytes.extend_from_slice(pcm);
    if pcm.len() % 2 == 1 {
        bytes.push(0);
        let size = 37 + pcm.len() as u32;
        bytes[4..8].copy_from_slice(&size.to_le_bytes());
    }
    bytes
}

/// The PCM samples and format of a WAV whose header sizes may be placeholders,
/// as streaming encoders write them: the `data` chunk runs to the end then.
pub fn wavePcm(bytes: &[u8]) -> Option<(&[u8], u32, u16, u16)> {
    if !bytes.starts_with(b"RIFF") || bytes.get(8..12) != Some(b"WAVE") {
        return None;
    }
    let mut offset = 12;
    let mut format = None;
    while offset + 8 <= bytes.len() {
        let size = read32(bytes, offset + 4)? as usize;
        let start = offset + 8;
        match &bytes[offset..offset + 4] {
            b"fmt " => {
                let chunk = bytes.get(start..start + 16)?;
                if read16(chunk, 0)? != 1 {
                    return None;
                }
                format = Some((read32(chunk, 4)?, read16(chunk, 2)?, read16(chunk, 14)?));
            }
            b"data" => {
                let (rate, channels, bits) = format?;
                let end = start.saturating_add(size).min(bytes.len());
                let frame = usize::from(channels * bits / 8).max(1);
                let end = start + (end - start) / frame * frame;
                return Some((&bytes[start..end], rate, channels, bits));
            }
            _ => {}
        }
        offset = start.checked_add(size)?.checked_add(size % 2)?;
    }
    None
}

fn readBe32(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_be_bytes(
        bytes.get(offset..offset + 4)?.try_into().ok()?,
    ))
}

fn readBe64(bytes: &[u8], offset: usize) -> Option<u64> {
    Some(u64::from_be_bytes(
        bytes.get(offset..offset + 8)?.try_into().ok()?,
    ))
}

/// The boxes of an ISO media file between `start` and `end`: type, body start and body end.
fn boxes(bytes: &[u8], start: usize, end: usize) -> Vec<(&[u8], usize, usize)> {
    let mut result = Vec::new();
    let mut offset = start;
    while offset + 8 <= end {
        let Some(size) = readBe32(bytes, offset) else {
            break;
        };
        let kind = &bytes[offset + 4..offset + 8];
        let (header, size) = match size {
            0 => (8, (end - offset) as u64),
            1 => match readBe64(bytes, offset + 8) {
                Some(size) => (16, size),
                None => break,
            },
            size => (8, u64::from(size)),
        };
        let Some(next) = offset
            .checked_add(size as usize)
            .filter(|next| *next <= end && size >= header as u64)
        else {
            break;
        };
        result.push((kind, offset + header, next));
        offset = next;
    }
    result
}

/// An MP4 video: its duration and frame size when the movie header and a video track say so.
pub fn inspectVideo(bytes: &[u8]) -> Result<Media> {
    if bytes.get(4..8) != Some(b"ftyp") {
        return Err(Fault::new("media.format", "Video is not an MP4 file"));
    }
    let mut properties = serde_json::Map::new();
    if let Some((_, start, end)) = boxes(bytes, 0, bytes.len())
        .into_iter()
        .find(|(kind, ..)| *kind == b"moov")
    {
        for (kind, body, bodyEnd) in boxes(bytes, start, end) {
            if kind == b"mvhd" {
                let header = &bytes[body..bodyEnd];
                let version = header.first().copied().unwrap_or(0);
                let (scale, duration) = if version == 1 {
                    (readBe32(header, 20), readBe64(header, 24))
                } else {
                    (readBe32(header, 12), readBe32(header, 16).map(u64::from))
                };
                if let (Some(scale), Some(duration)) = (scale.filter(|scale| *scale > 0), duration)
                {
                    let millis = u128::from(duration) * 1000 / u128::from(scale);
                    if let Ok(millis) = u64::try_from(millis) {
                        properties.insert("durationMs".into(), json!(millis));
                    }
                }
            }
            if kind == b"trak" {
                for (inner, at, end) in boxes(bytes, body, bodyEnd) {
                    if inner == b"tkhd" && !properties.contains_key("width") {
                        let header = &bytes[at..end];
                        let version = header.first().copied().unwrap_or(0);
                        let offset = if version == 1 { 88 } else { 76 };
                        if let (Some(width), Some(height)) =
                            (readBe32(header, offset), readBe32(header, offset + 4))
                        {
                            if width >> 16 > 0 && height >> 16 > 0 {
                                properties.insert("width".into(), json!(width >> 16));
                                properties.insert("height".into(), json!(height >> 16));
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(Media {
        contentType: "video/mp4",
        properties: Value::Object(properties),
    })
}
