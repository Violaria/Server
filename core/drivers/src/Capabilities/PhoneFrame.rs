//! A private reader installed on one invocation's copy of the vision driver.
//! It has no backing store, lookup registry, publication path or retry.
use super::*;
use ArmillaryProtocol::ArtifactRef;
use ArmillaryServerPorts::{SessionArtifacts, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};
use image::{ExtendedColorType, ImageEncoder, codecs::png::PngEncoder};
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

pub struct PhoneFrame {
    Source: ArtifactRef,
    Until: Instant,
    Bytes: Mutex<Option<Vec<u8>>>,
}

fn Denied() -> Fault {
    Fault::New("Phone.Denied", "Private phone frame is unavailable")
}

impl PhoneFrame {
    pub fn New(Session: &str, Id: String, Pixels: &str) -> Result<Self> {
        if Pixels.len() != 10924 {
            return Err(Denied());
        }
        let Samples = STANDARD.decode(Pixels).map_err(|_| Denied())?;
        if Samples.len() != 256 * 32 {
            return Err(Denied());
        }
        let mut Bytes = Vec::new();
        PngEncoder::new(&mut Bytes)
            .write_image(&Samples, 256, 32, ExtendedColorType::L8)
            .map_err(|_| Denied())?;
        Ok(Self {
            Source: ArtifactRef {
                Id,
                Owner: SessionArtifacts(Session),
                Sha256: Digest(&Bytes),
                Size: Bytes.len().to_string(),
                MediaType: "image/png".into(),
                Metadata: json!({"Kind":"ImageAttachment","PhoneButton":true}),
            },
            Until: Instant::now() + Duration::from_secs(5),
            Bytes: Mutex::new(Some(Bytes)),
        })
    }

    pub fn Screen(Session: &str, Id: String, Frame: &str) -> Result<Self> {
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
        let mut Bytes = Vec::new();
        JpegEncoder::new_with_quality(&mut Bytes, 90)
            .encode_image(&Image)
            .map_err(|_| Denied())?;
        Ok(Self {
            Source: ArtifactRef {
                Id,
                Owner: SessionArtifacts(Session),
                Sha256: Digest(&Bytes),
                Size: Bytes.len().to_string(),
                MediaType: "image/jpeg".into(),
                Metadata: json!({"Kind":"ImageAttachment","PhoneScreen":true}),
            },
            Until: Instant::now() + Duration::from_secs(5),
            Bytes: Mutex::new(Some(Bytes)),
        })
    }

    fn Check(&self, Session: &str, Id: &str) -> Result<()> {
        if self.Source.Owner.Id != Session || self.Source.Id != Id || Instant::now() >= self.Until {
            return Err(Denied());
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl SessionMediaPort for PhoneFrame {
    async fn Describe(&self, Session: &str, Id: &str) -> Result<ArtifactRef> {
        self.Check(Session, Id)?;
        if self.Bytes.lock().map_err(|_| Denied())?.is_none() {
            return Err(Denied());
        }
        Ok(self.Source.clone())
    }
    async fn Read(&self, Session: &str, Id: &str, Limit: usize) -> Result<(ArtifactRef, Vec<u8>)> {
        self.Check(Session, Id)?;
        let Bytes = self
            .Bytes
            .lock()
            .map_err(|_| Denied())?
            .take()
            .filter(|B| B.len() <= Limit)
            .ok_or_else(Denied)?;
        Ok((self.Source.clone(), Bytes))
    }
    async fn PublishMedia(&self, _: &str, _: &[u8], _: &str, _: Value) -> Result<ArtifactRef> {
        Err(Denied())
    }
}

// Accept only the literal loopback endpoint. The transport uses its proxy-free,
// non-redirecting client for this address.
pub fn LocalPhoneEndpoint(Endpoint: &str) -> bool {
    let Some(Rest) = Endpoint.strip_prefix("http://127.0.0.1:") else {
        return false;
    };
    let Port = Rest.strip_suffix("/v1").unwrap_or(Rest);
    Port.parse::<u16>()
        .is_ok_and(|N| N != 0 && N.to_string() == Port)
}

pub const PhoneLabels: &[&str] = &[
    "Counter", "Dialog", "Back", "Next", "Search", "Menu", "Close", "Play", "Pause", "Stop", "Add",
    "Remove", "Settings", "Clock", "Timer", "Alarm", "Unknown",
];

pub(super) fn Classification(Text: &str, Usage: &Value) -> Result<CapabilityOutput> {
    let Label = Text.trim();
    if !PhoneLabels.contains(&Label) {
        return Err(InvalidOutput("Invalid button classification"));
    }
    let Data = json!({"Label":Label,"Untrusted":true});
    Filtered(Data, Usage)
}

pub(super) fn Location(Text: &str, Usage: &Value) -> Result<CapabilityOutput> {
    let Text = Text.trim();
    if Text == "null" {
        return Filtered(json!({"Point":null,"Untrusted":true}), Usage);
    }
    let [X, Y] = serde_json::from_str::<[u64; 2]>(Text)
        .map_err(|_| InvalidOutput("Invalid visual point"))?;
    if X > 1000 || Y > 1000 {
        return Err(InvalidOutput("Visual point out of range"));
    }
    Filtered(json!({"Point":{"X":X,"Y":Y},"Untrusted":true}), Usage)
}
fn Filtered(Data: Value, Usage: &Value) -> Result<CapabilityOutput> {
    let mut Counts = json!({});
    for Key in ["prompt_tokens", "completion_tokens", "total_tokens"] {
        if let Some(N) = Usage[Key].as_u64() {
            Counts[Key] = json!(N);
        }
    }
    Ok(CapabilityOutput {
        Summary: Data.clone(),
        Data,
        Usage: Counts,
        Artifacts: vec![],
    })
}

// Keep the normal Vision.Describe contract. Only filtered coordinates or
// a classification can enter Text. The image URI is never part of Source.
pub(super) fn Describe(mut Output: CapabilityOutput, Source: &Value) -> CapabilityOutput {
    Output.Data = json!({"Text":Output.Data.to_string(),"Source":{
        "ArtifactId":Source["ArtifactId"],"Sha256":Source["Sha256"]}});
    Output
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn PrivateResultsUseTheDescribeEnvelope() {
        let Source = json!({"ArtifactId":"frame","Sha256":"a".repeat(64),"Uri":"private"});
        let Output = Describe(Location("[10,20]", &json!({})).unwrap(), &Source);
        assert_eq!(
            Output.Data["Source"],
            json!({"ArtifactId":"frame","Sha256":"a".repeat(64)})
        );
        let Text: Value = serde_json::from_str(Output.Data["Text"].as_str().unwrap()).unwrap();
        assert_eq!(Text, Output.Summary);
        assert_eq!(Text["Point"], json!({"X":10,"Y":20}));
    }
    #[test]
    fn OnlyBoundedCoordinatesLeaveVision() {
        for Text in ["[1001,1]", "[-1,1]", "[1,1] extra", "[0,0,1,1]", "[1.5,2]"] {
            assert!(Location(Text, &json!({})).is_err());
        }
        assert_eq!(
            Location("[42, 500]", &json!({"other":"private"}))
                .unwrap()
                .Data["Point"],
            json!({"X":42,"Y":500})
        );
        assert!(Location("null", &json!({})).unwrap().Data["Point"].is_null());
    }
    #[tokio::test]
    async fn SessionBoundSingleRead() {
        let Create =
            || PhoneFrame::New("owner", "frame".into(), &STANDARD.encode([17u8; 8192])).unwrap();
        let Frame = Create();
        assert!(Frame.Read("other", "frame", 20000).await.is_err());
        assert!(Frame.Read("owner", "other", 20000).await.is_err());
        let (_, Bytes) = Frame.Read("owner", "frame", 20000).await.unwrap();
        assert_eq!(
            image::load_from_memory(&Bytes)
                .unwrap()
                .to_luma8()
                .into_raw(),
            vec![17; 8192]
        );
        assert!(Frame.Read("owner", "frame", 20000).await.is_err());
        assert!(Frame.Describe("owner", "frame").await.is_err());
        let mut Old = Create();
        Old.Until = Instant::now();
        assert!(Old.Read("owner", "frame", 20000).await.is_err());
        assert!(PhoneFrame::New("owner", "frame".into(), &STANDARD.encode([0u8; 8193])).is_err());
    }
    #[test]
    fn NoExternalTargetsOrFreeformOutput() {
        assert!(LocalPhoneEndpoint("http://127.0.0.1:8000/v1"));
        for Url in [
            "https://example.org",
            "http://127.0.0.1:80@remote",
            "http://localhost:8000",
            "http://127.0.0.1:8000/redirect",
            "http://127.0.0.1:0",
            "http://127.0.0.1:8?url=remote",
        ] {
            assert!(!LocalPhoneEndpoint(Url));
        }
        assert!(Classification("Timer", &json!({})).is_ok());
        assert!(Classification("Counter\nprivate", &json!({})).is_err());
        let Output = Classification(
            "Dialog",
            &json!({"prompt_tokens":9,"total_tokens":"private","other":"private"}),
        )
        .unwrap();
        assert_eq!(Output.Usage, json!({"prompt_tokens":9}));
        assert_eq!(Output.Summary, json!({"Label":"Dialog","Untrusted":true}));
        assert_eq!(Output.Summary, Output.Data);
        assert!(Output.Artifacts.is_empty());
    }
}
