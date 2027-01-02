//! Bounded JPEG conversion shared by session and realtime images.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
fn Denied() -> Fault {
    Fault::New("Phone.Denied", "Invalid screen image")
}
/// A picture in the size its node made for reading. Points refer to its
/// pixels, so it goes to the model as it is or not at all.
pub fn Bytes(Frame: &str, Size: (u64, u64)) -> Result<Vec<u8>> {
    use image::{ImageFormat, ImageReader};
    if Frame.len() > 699052 {
        return Err(Denied());
    }
    let Raw = STANDARD.decode(Frame).map_err(|_| Denied())?;
    let (Width, Height) = ImageReader::with_format(std::io::Cursor::new(&Raw), ImageFormat::Jpeg)
        .into_dimensions()
        .map_err(|_| Denied())?;
    if (u64::from(Width), u64::from(Height)) != Size || Width.max(Height) > 2048 {
        return Err(Denied());
    }
    Ok(Raw)
}
/// A coarse grey copy that two pictures are compared by.
pub fn Sketch(Jpeg: &[u8]) -> Result<Vec<u8>> {
    use image::{ImageFormat, imageops::FilterType};
    let Image =
        image::load_from_memory_with_format(Jpeg, ImageFormat::Jpeg).map_err(|_| Denied())?;
    let Small = Image.resize_exact(256, 144, FilterType::Triangle);
    Ok(Small.into_luma8().into_raw())
}
/// The four corners of a picture, each a little over half as wide and high, so
/// that what lies on a seam is whole in one of them.
pub fn Corners(Frame: &str) -> Result<Vec<String>> {
    use image::{ImageFormat, codecs::jpeg::JpegEncoder};
    let Raw = STANDARD.decode(Frame).map_err(|_| Denied())?;
    let Image =
        image::load_from_memory_with_format(&Raw, ImageFormat::Jpeg).map_err(|_| Denied())?;
    let (Width, Height) = (Image.width() * 11 / 20, Image.height() * 11 / 20);
    let (Right, Bottom) = (Image.width() - Width, Image.height() - Height);
    [(0, 0), (Right, 0), (0, Bottom), (Right, Bottom)]
        .into_iter()
        .map(|(X, Y)| {
            let mut Bytes = Vec::new();
            JpegEncoder::new_with_quality(&mut Bytes, 90)
                .encode_image(&Image.crop_imm(X, Y, Width, Height))
                .map_err(|_| Denied())?;
            Ok(STANDARD.encode(Bytes))
        })
        .collect()
}
/// A picture whose longer side has at most this many pixels.
pub fn Reduce(Frame: &str, Longest: u32) -> Result<Vec<u8>> {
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
    if W.max(H) <= Longest {
        return Ok(Raw);
    }
    let Image = Image.thumbnail(Longest, Longest);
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
    fn APictureForReadingKeepsItsPixels() {
        use image::codecs::jpeg::JpegEncoder;
        let mut Raw = Vec::new();
        JpegEncoder::new(&mut Raw)
            .encode_image(&image::RgbImage::new(1568, 882))
            .unwrap();
        let Text = STANDARD.encode(&Raw);
        assert_eq!(super::Bytes(&Text, (1568, 882)).unwrap(), Raw);
        assert!(super::Bytes(&Text, (1920, 1080)).is_err());
        assert!(super::Bytes(&Text[4..], (1568, 882)).is_err());
    }
    #[test]
    fn TheCornersOfAPictureOverlapAndKeepItsScale() {
        use image::{ImageFormat, Rgb, RgbImage, codecs::jpeg::JpegEncoder};
        let Mark = |X, Y| Rgb([if X >= 1500 && Y >= 850 { 250 } else { 10 }; 3]);
        let mut Raw = Vec::new();
        JpegEncoder::new(&mut Raw)
            .encode_image(&RgbImage::from_fn(1568, 882, Mark))
            .unwrap();
        let Corners = Corners(&STANDARD.encode(&Raw)).unwrap();
        let Lit = Corners.iter().map(|Corner| {
            let Raw = STANDARD.decode(Corner).unwrap();
            let Part = image::load_from_memory_with_format(&Raw, ImageFormat::Jpeg).unwrap();
            assert_eq!((Part.width(), Part.height()), (862, 485));
            Part.to_luma8().get_pixel(855, 480).0[0] > 200
        });
        assert_eq!(Lit.collect::<Vec<_>>(), [false, false, false, true]);
    }
    #[test]
    fn ASketchTellsAClockDigitFromCaptureNoise() {
        use image::{Rgb, RgbImage, codecs::jpeg::JpegEncoder};
        let Draw = |Paint: &dyn Fn(u32, u32) -> u8| {
            let Picture = RgbImage::from_fn(1568, 882, |X, Y| Rgb([Paint(X, Y); 3]));
            let mut Raw = Vec::new();
            JpegEncoder::new_with_quality(&mut Raw, 80)
                .encode_image(&Picture)
                .unwrap();
            Sketch(&Raw).unwrap()
        };
        let Plain = Draw(&|_, _| 200);
        let Noisy = Draw(&|X, Y| 198 + ((X * 7 + Y * 13) % 5) as u8);
        // One stroke of a small digit that was not there before.
        let Ticked = Draw(&|X, Y| {
            let Stroke = (501..507).contains(&X) && Y == 303 || X == 501 && (303..308).contains(&Y);
            if Stroke { 40 } else { 200 }
        });
        let Most = |Other: &[u8]| {
            let Pairs = Plain.iter().zip(Other);
            Pairs.map(|(A, B)| A.abs_diff(*B)).max().unwrap()
        };
        assert!(Most(&Noisy) < 8, "{}", Most(&Noisy));
        assert!(Most(&Ticked) > 16, "{}", Most(&Ticked));
    }
    #[test]
    fn MalformedOrOversizedSamplesCannotBecomeAttachments() {
        assert!(Reduce("////", 960).is_err());
        assert!(Reduce(&"A".repeat(699053), 960).is_err());
    }
}
