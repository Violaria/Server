//! Bounded JPEG conversion shared by session and realtime images.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
fn Denied() -> Fault {
    Fault::New("Phone.Denied", "Invalid screen image")
}
pub fn Reduce(Frame: &str) -> Result<Vec<u8>> {
    if Frame.len() > 699052 {
        return Err(Denied());
    }
    use image::{ImageFormat, ImageReader, codecs::jpeg::JpegEncoder};
    let Raw = STANDARD.decode(Frame).map_err(|_| Denied())?;
    let (W, H) = ImageReader::with_format(std::io::Cursor::new(&Raw), ImageFormat::Jpeg)
        .into_dimensions()
        .map_err(|_| Denied())?;
    if W == 0 || H == 0 || W > 2048 || H > 2048 || Raw.len() > 524288 {
        return Err(Denied());
    }
    let Image =
        image::load_from_memory_with_format(&Raw, ImageFormat::Jpeg).map_err(|_| Denied())?;
    let Image = if W.max(H) > 960 {
        Image.thumbnail(960, 960)
    } else {
        Image
    };
    let mut Bytes = Vec::new();
    JpegEncoder::new_with_quality(&mut Bytes, 90)
        .encode_image(&Image)
        .map_err(|_| Denied())?;
    if Bytes.len() > 524288 {
        return Err(Denied());
    }
    Ok(Bytes)
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn MalformedOrOversizedSamplesCannotBecomeAttachments() {
        assert!(Reduce("////").is_err());
        assert!(Reduce(&"A".repeat(699053)).is_err());
    }
}
