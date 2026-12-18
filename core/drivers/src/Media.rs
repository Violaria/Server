//! Shared admission of image and PCM WAV artifacts.
use ArmillaryProtocol::{ArtifactRef, LimitImageAttachmentDimension};
use ArmillaryServerPorts::{Fault, Result};
use image::{GenericImageView, ImageFormat, ImageReader, Limits};
use serde_json::{Value, json};
use std::io::Cursor;

pub struct Media {
    pub ContentType: &'static str,
    pub Properties: Value,
}

/// Admits an imported attachment: an image or WAV as `Inspect` does, or a PDF document.
pub fn InspectAttachment(Bytes: &[u8]) -> Result<Media> {
    if Bytes.starts_with(b"%PDF-") {
        let Tail = &Bytes[Bytes.len().saturating_sub(1024)..];
        if !Tail.windows(5).any(|Window| Window == b"%%EOF") {
            return Err(Fault::New(
                "Attachment.Invalid",
                "PDF has no end-of-file marker",
            ));
        }
        return Ok(Media {
            ContentType: "application/pdf",
            Properties: json!({}),
        });
    }
    Inspect(Bytes)
}

pub fn Inspect(Bytes: &[u8]) -> Result<Media> {
    if Bytes.starts_with(b"RIFF") && Bytes.get(8..12) == Some(b"WAVE") {
        return InspectWave(Bytes);
    }
    let Format = image::guess_format(Bytes).map_err(|_| Unsupported())?;
    let ContentType = match Format {
        ImageFormat::Png => "image/png",
        ImageFormat::Jpeg => "image/jpeg",
        _ => return Err(Unsupported()),
    };
    let mut Reader = ImageReader::with_format(Cursor::new(Bytes), Format);
    let mut Limits = Limits::default();
    Limits.max_image_width = Some(LimitImageAttachmentDimension as u32);
    Limits.max_image_height = Some(LimitImageAttachmentDimension as u32);
    Limits.max_alloc = Some(160 * 1024 * 1024);
    Reader.limits(Limits);
    let Image = Reader.decode().map_err(|Error| match Error {
        image::ImageError::Limits(_) => {
            Fault::New("Attachment.Limit", "Image exceeds its decoded limits")
        }
        _ => Fault::New("Attachment.Invalid", "Image cannot be decoded"),
    })?;
    let (Width, Height) = Image.dimensions();
    Ok(Media {
        ContentType,
        Properties: json!({"Width":Width,"Height":Height}),
    })
}

fn Unsupported() -> Fault {
    Fault::New(
        "Attachment.Format",
        "Attachment must be PNG, JPEG, PDF or PCM WAV",
    )
}

#[derive(Clone, Copy)]
struct WaveFormat {
    Channels: u64,
    SampleRate: u64,
    Bits: u64,
    FrameBytes: u64,
}

fn InspectWave(Bytes: &[u8]) -> Result<Media> {
    let Invalid = || {
        Fault::New(
            "Attachment.Invalid",
            "WAV has an invalid or unsupported PCM structure",
        )
    };
    let Size = Read32(Bytes, 4).ok_or_else(Invalid)? as usize;
    if Size.checked_add(8) != Some(Bytes.len()) {
        return Err(Invalid());
    }
    let mut Offset = 12;
    let mut Format = None;
    let mut DataBytes = None;
    while Offset < Bytes.len() {
        let Header = Bytes.get(Offset..Offset + 8).ok_or_else(Invalid)?;
        let Size = Read32(Header, 4).ok_or_else(Invalid)? as usize;
        let Start = Offset + 8;
        let End = Start.checked_add(Size).ok_or_else(Invalid)?;
        let Chunk = Bytes.get(Start..End).ok_or_else(Invalid)?;
        match &Header[..4] {
            b"fmt " if Format.is_none() => Format = Some(WaveFormat(Chunk).ok_or_else(Invalid)?),
            b"data" if DataBytes.is_none() => DataBytes = Some(Size as u64),
            b"fmt " | b"data" => return Err(Invalid()),
            _ => {}
        }
        Offset = End + Size % 2;
        if Offset > Bytes.len() {
            return Err(Invalid());
        }
    }
    let Spec = Format.ok_or_else(Invalid)?;
    let Size = DataBytes.ok_or_else(Invalid)?;
    if Size == 0 || Size % Spec.FrameBytes != 0 {
        return Err(Invalid());
    }
    let Frames = Size / Spec.FrameBytes;
    if Frames > Spec.SampleRate * 300 {
        return Err(Fault::New(
            "Attachment.Limit",
            "WAV exceeds the five-minute limit",
        ));
    }
    Ok(Media {
        ContentType: "audio/wav",
        Properties: json!({
            "SampleRate":Spec.SampleRate,"Channels":Spec.Channels,
            "BitsPerSample":Spec.Bits,"DurationMs":Frames*1000/Spec.SampleRate
        }),
    })
}

fn WaveFormat(Bytes: &[u8]) -> Option<WaveFormat> {
    if Read16(Bytes, 0)? != 1 {
        return None;
    }
    let Channels = u64::from(Read16(Bytes, 2)?);
    let SampleRate = u64::from(Read32(Bytes, 4)?);
    let Bits = u64::from(Read16(Bytes, 14)?);
    let FrameBytes = Channels * Bits / 8;
    if !matches!(Channels, 1 | 2)
        || !(8000..=96000).contains(&SampleRate)
        || !matches!(Bits, 8 | 16 | 24 | 32)
        || u64::from(Read16(Bytes, 12)?) != FrameBytes
        || u64::from(Read32(Bytes, 8)?) != SampleRate * FrameBytes
    {
        return None;
    }
    Some(WaveFormat {
        Channels,
        SampleRate,
        Bits,
        FrameBytes,
    })
}

fn Read16(Bytes: &[u8], Offset: usize) -> Option<u16> {
    Some(u16::from_le_bytes(
        Bytes.get(Offset..Offset + 2)?.try_into().ok()?,
    ))
}

fn Read32(Bytes: &[u8], Offset: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        Bytes.get(Offset..Offset + 4)?.try_into().ok()?,
    ))
}

pub(crate) fn Require(Ref_: &ArtifactRef, Types: &[&str]) -> Result<()> {
    if !Types.contains(&Ref_.MediaType.as_str())
        || !matches!(
            Ref_.Metadata["Kind"].as_str(),
            Some("ImageAttachment" | "AudioAttachment" | "MediaResult")
        )
    {
        return Err(Fault::New(
            "Capability.Input",
            "Artifact is not a supported media input",
        ));
    }
    Ok(())
}

/// A mono or stereo PCM WAV of `pcm`, little-endian samples of `bits` bits.
pub fn Wave(Pcm: &[u8], SampleRate: u32, Channels: u16, Bits: u16) -> Vec<u8> {
    let FrameBytes = Channels * Bits / 8;
    let mut Bytes = Vec::with_capacity(44 + Pcm.len());
    Bytes.extend_from_slice(b"RIFF");
    Bytes.extend_from_slice(&(36 + Pcm.len() as u32).to_le_bytes());
    Bytes.extend_from_slice(b"WAVEfmt ");
    Bytes.extend_from_slice(&16u32.to_le_bytes());
    Bytes.extend_from_slice(&1u16.to_le_bytes());
    Bytes.extend_from_slice(&Channels.to_le_bytes());
    Bytes.extend_from_slice(&SampleRate.to_le_bytes());
    Bytes.extend_from_slice(&(SampleRate * u32::from(FrameBytes)).to_le_bytes());
    Bytes.extend_from_slice(&FrameBytes.to_le_bytes());
    Bytes.extend_from_slice(&Bits.to_le_bytes());
    Bytes.extend_from_slice(b"data");
    Bytes.extend_from_slice(&(Pcm.len() as u32).to_le_bytes());
    Bytes.extend_from_slice(Pcm);
    if Pcm.len() % 2 == 1 {
        Bytes.push(0);
        let Size = 37 + Pcm.len() as u32;
        Bytes[4..8].copy_from_slice(&Size.to_le_bytes());
    }
    Bytes
}

/// The PCM samples and format of a WAV whose header sizes may be placeholders,
/// as streaming encoders write them: the `data` chunk runs to the end then.
pub fn WavePcm(Bytes: &[u8]) -> Option<(&[u8], u32, u16, u16)> {
    if !Bytes.starts_with(b"RIFF") || Bytes.get(8..12) != Some(b"WAVE") {
        return None;
    }
    let mut Offset = 12;
    let mut Format = None;
    while Offset + 8 <= Bytes.len() {
        let Size = Read32(Bytes, Offset + 4)? as usize;
        let Start = Offset + 8;
        match &Bytes[Offset..Offset + 4] {
            b"fmt " => {
                let Chunk = Bytes.get(Start..Start + 16)?;
                if Read16(Chunk, 0)? != 1 {
                    return None;
                }
                Format = Some((Read32(Chunk, 4)?, Read16(Chunk, 2)?, Read16(Chunk, 14)?));
            }
            b"data" => {
                let (Rate, Channels, Bits) = Format?;
                let End = Start.saturating_add(Size).min(Bytes.len());
                let Frame = usize::from(Channels * Bits / 8).max(1);
                let End = Start + (End - Start) / Frame * Frame;
                return Some((&Bytes[Start..End], Rate, Channels, Bits));
            }
            _ => {}
        }
        Offset = Start.checked_add(Size)?.checked_add(Size % 2)?;
    }
    None
}

fn ReadBe32(Bytes: &[u8], Offset: usize) -> Option<u32> {
    Some(u32::from_be_bytes(
        Bytes.get(Offset..Offset + 4)?.try_into().ok()?,
    ))
}

fn ReadBe64(Bytes: &[u8], Offset: usize) -> Option<u64> {
    Some(u64::from_be_bytes(
        Bytes.get(Offset..Offset + 8)?.try_into().ok()?,
    ))
}

/// The boxes of an ISO media file between `start` and `end`: type, body start and body end.
fn Boxes(Bytes: &[u8], Start: usize, End: usize) -> Vec<(&[u8], usize, usize)> {
    let mut Result = Vec::new();
    let mut Offset = Start;
    while Offset + 8 <= End {
        let Some(Size) = ReadBe32(Bytes, Offset) else {
            break;
        };
        let Kind = &Bytes[Offset + 4..Offset + 8];
        let (Header, Size) = match Size {
            0 => (8, (End - Offset) as u64),
            1 => match ReadBe64(Bytes, Offset + 8) {
                Some(Size) => (16, Size),
                None => break,
            },
            Size => (8, u64::from(Size)),
        };
        let Some(Next) = Offset
            .checked_add(Size as usize)
            .filter(|Next| *Next <= End && Size >= Header as u64)
        else {
            break;
        };
        Result.push((Kind, Offset + Header, Next));
        Offset = Next;
    }
    Result
}

/// An MP4 video: its duration and frame size when the movie header and a video track say so.
pub fn InspectVideo(Bytes: &[u8]) -> Result<Media> {
    if Bytes.get(4..8) != Some(b"ftyp") {
        return Err(Fault::New("Media.Format", "Video is not an MP4 file"));
    }
    let mut Properties = serde_json::Map::new();
    if let Some((_, Start, End)) = Boxes(Bytes, 0, Bytes.len())
        .into_iter()
        .find(|(Kind, ..)| *Kind == b"moov")
    {
        for (Kind, Body, BodyEnd) in Boxes(Bytes, Start, End) {
            if Kind == b"mvhd" {
                let Header = &Bytes[Body..BodyEnd];
                let Version = Header.first().map_or(0, |Value| *Value);
                let (Scale, Duration) = if Version == 1 {
                    (ReadBe32(Header, 20), ReadBe64(Header, 24))
                } else {
                    (ReadBe32(Header, 12), ReadBe32(Header, 16).map(u64::from))
                };
                if let (Some(Scale), Some(Duration)) = (Scale.filter(|Scale| *Scale > 0), Duration)
                {
                    let Millis = u128::from(Duration) * 1000 / u128::from(Scale);
                    if let Ok(Millis) = u64::try_from(Millis) {
                        Properties.insert("DurationMs".into(), json!(Millis));
                    }
                }
            }
            if Kind == b"trak" {
                for (Inner, At, End) in Boxes(Bytes, Body, BodyEnd) {
                    if Inner == b"tkhd" && !Properties.contains_key("Width") {
                        let Header = &Bytes[At..End];
                        let Version = Header.first().map_or(0, |Value| *Value);
                        let Offset = if Version == 1 { 88 } else { 76 };
                        if let (Some(Width), Some(Height)) =
                            (ReadBe32(Header, Offset), ReadBe32(Header, Offset + 4))
                        {
                            if Width >> 16 > 0 && Height >> 16 > 0 {
                                Properties.insert("Width".into(), json!(Width >> 16));
                                Properties.insert("Height".into(), json!(Height >> 16));
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(Media {
        ContentType: "video/mp4",
        Properties: Value::Object(Properties),
    })
}

/// Bitrates of MPEG-1 Layer III, in kbit/s, by header index.
const Mpeg1Bitrates: [u32; 15] = [
    0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320,
];
/// Bitrates of MPEG-2 and MPEG-2.5 Layer III, in kbit/s, by header index.
const Mpeg2Bitrates: [u32; 15] = [0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160];

/// One Layer III frame header: its length in bytes, sample rate, samples and channels.
fn MpegFrame(Header: &[u8]) -> Option<(usize, u32, u32, u64)> {
    let [First, Second, Third, Fourth] = *Header.get(..4)? else {
        return None;
    };
    if First != 0xFF || Second & 0xE0 != 0xE0 || (Second >> 1) & 3 != 1 {
        return None;
    }
    let Version = (Second >> 3) & 3;
    let (Bitrates, Rates, Samples, Coefficient): (&[u32; 15], [u32; 3], u32, u32) = match Version {
        3 => (&Mpeg1Bitrates, [44100, 48000, 32000], 1152, 144),
        2 => (&Mpeg2Bitrates, [22050, 24000, 16000], 576, 72),
        0 => (&Mpeg2Bitrates, [11025, 12000, 8000], 576, 72),
        _ => return None,
    };
    let Bitrate = *Bitrates.get(usize::from(Third >> 4))?;
    let Rate = *Rates.get(usize::from((Third >> 2) & 3))?;
    if Bitrate == 0 {
        return None;
    }
    let Length = (Coefficient * Bitrate * 1000 / Rate + u32::from((Third >> 1) & 1)) as usize;
    let Channels = if Fourth >> 6 == 3 { 1 } else { 2 };
    Some((Length, Rate, Samples, Channels))
}

/// Admits an MP3 (MPEG Layer III) by walking its frames: an optional ID3v2 tag,
/// frames of one sample rate to the end, and an optional ID3v1 tag after them.
pub fn InspectMpeg(Bytes: &[u8]) -> Result<Media> {
    let Invalid = || Fault::New("Capability.Output", "Audio is not a valid MP3 stream");
    let mut Offset = 0usize;
    if Bytes.starts_with(b"ID3") {
        let Size = Bytes
            .get(6..10)
            .filter(|Size| Size.iter().all(|Byte| Byte & 0x80 == 0))
            .ok_or_else(Invalid)?
            .iter()
            .fold(0usize, |Total, Byte| (Total << 7) | usize::from(*Byte));
        let Footer = if Bytes[5] & 0x10 != 0 { 10 } else { 0 };
        Offset = 10 + Size + Footer;
    }
    let End = if Bytes.len() >= 128 && Bytes[Bytes.len() - 128..].starts_with(b"TAG") {
        Bytes.len() - 128
    } else {
        Bytes.len()
    };
    let mut Format = None;
    let mut Samples = 0u64;
    while Offset < End {
        let (Length, Rate, FrameSamples, Channels) =
            MpegFrame(&Bytes[Offset..End]).ok_or_else(Invalid)?;
        if Format.is_some_and(|(Known, _)| Known != Rate) || Offset + Length > End {
            return Err(Invalid());
        }
        Format = Some((
            Rate,
            Format.map_or(Channels, |(_, Known): (u32, u64)| Known.max(Channels)),
        ));
        Samples += u64::from(FrameSamples);
        Offset += Length;
    }
    let (Rate, Channels) = Format.ok_or_else(Invalid)?;
    Ok(Media {
        ContentType: "audio/mpeg",
        Properties: json!({
            "SampleRate":Rate,"Channels":Channels,
            "DurationMs":Samples * 1000 / u64::from(Rate)
        }),
    })
}

#[cfg(test)]
mod MpegTests {
    use super::*;

    /// A stream of `count` MPEG-1 Layer III frames of 128 kbit/s at 44.1 kHz.
    fn Stream(Count: usize, Mono: bool) -> Vec<u8> {
        let Header = [0xFF, 0xFB, 0x90, if Mono { 0xC4 } else { 0x44 }];
        let Length = 144 * 128_000 / 44_100;
        let mut Bytes = Vec::new();
        for _ in 0..Count {
            Bytes.extend_from_slice(&Header);
            Bytes.resize(Bytes.len() + Length - 4, 0);
        }
        Bytes
    }

    #[test]
    fn DurationCountsFramesAfterTheTag() {
        let mut Bytes = b"ID3\x04\x00\x00\x00\x00\x00\x05".to_vec();
        Bytes.extend_from_slice(&[0; 5]);
        Bytes.extend(Stream(100, false));
        let Media = InspectMpeg(&Bytes).expect("mp3");
        assert_eq!(Media.ContentType, "audio/mpeg");
        assert_eq!(Media.Properties["DurationMs"], 100 * 1152 * 1000 / 44100);
        assert_eq!(Media.Properties["Channels"], 2);
        let Mono = InspectMpeg(&Stream(3, true)).expect("mono");
        assert_eq!(Mono.Properties["Channels"], 1);
    }

    #[test]
    fn TruncatedOrForeignBytesAreRefused() {
        let Bytes = Stream(10, false);
        assert!(InspectMpeg(&Bytes[..Bytes.len() - 5]).is_err());
        assert!(InspectMpeg(b"RIFF....WAVE").is_err());
        assert!(InspectMpeg(&[]).is_err());
        let mut Mixed = Stream(2, false);
        Mixed.extend_from_slice(&[0xFF, 0xFB, 0x98, 0x44]);
        Mixed.resize(Mixed.len() + 413, 0);
        assert!(InspectMpeg(&Mixed).is_err());
    }
}
