use ArmillaryProtocol::{
    ClassifyFault, DeviceHello, DeviceHelloProof, FaultClass, LimitDeviceHelloBytes,
    LimitDeviceHelloProofBytes,
};
use serde_json::{Value, json};

fn Vector() -> Value {
    serde_json::from_str(include_str!("../deviceHello.json")).unwrap()
}
fn Bytes(Value: &Value) -> Vec<u8> {
    serde_json::to_vec(Value).unwrap()
}

#[test]
fn SignedBytesMatchTheIndependentVector() {
    let Fixture = Vector();
    let Request = DeviceHello::Decode(&Bytes(&Fixture["Request"])).unwrap();
    let Proof = DeviceHelloProof::Decode(&Bytes(&Fixture["Proof"])).unwrap();
    let mut Binding = std::array::from_fn(|Index| 32 + Index as u8);
    let Record = Request.SigningInput(&Proof.Host, &Binding).unwrap();
    let Hex = Record
        .iter()
        .map(|Byte| format!("{Byte:02x}"))
        .collect::<Vec<_>>()
        .concat();
    assert_eq!(Fixture["Record"], Hex);
    Binding[0] ^= 1;
    assert_ne!(Record, Request.SigningInput(&Proof.Host, &Binding).unwrap());
}

#[test]
fn RefuseDuplicateUnknownOrTrailingDataBeforeItCanBeSigned() {
    let Request = Vector()["Request"].to_string();
    for Bad in [
        Request.replacen('{', r#"{"Version":"3.0","#, 1),
        Request.replacen('{', r#"{"Other":true,"#, 1),
        format!("{Request}{{}}"),
    ] {
        assert_eq!(
            DeviceHello::Decode(Bad.as_bytes()).unwrap_err(),
            "Device.InvalidHello"
        );
    }
    let Proof = Vector()["Proof"]
        .to_string()
        .replace(r#""Host":{"#, r#""Host":{"Capabilities":0,"#);
    assert!(DeviceHelloProof::Decode(Proof.as_bytes()).is_err());
}

#[test]
fn RejectMalformedOrUnsupportedHellos() {
    for (Field, Value) in [
        ("Challenge", json!("a".repeat(63))),
        ("Challenge", json!("A".repeat(64))),
        ("Version", json!("2.0")),
        ("Capabilities", json!(1)),
    ] {
        let mut Request = Vector()["Request"].take();
        Request[Field] = Value;
        assert!(DeviceHello::Decode(&Bytes(&Request)).is_err());
    }
    for Signature in ["Ed25519", "MlDsa65"] {
        let mut Proof = Vector()["Proof"].take();
        Proof[Signature] = json!("00");
        assert!(DeviceHelloProof::Decode(&Bytes(&Proof)).is_err());
        Proof.as_object_mut().unwrap().remove(Signature);
        assert!(DeviceHelloProof::Decode(&Bytes(&Proof)).is_err());
    }
    assert_eq!(ClassifyFault("Device.InvalidHello"), FaultClass::Invalid);
}

#[test]
fn EnforceWireCapsIncludingWhitespace() {
    let Fixture = Vector();
    let mut Request = Bytes(&Fixture["Request"]);
    Request.resize(LimitDeviceHelloBytes as usize, b' ');
    DeviceHello::Decode(&Request).unwrap();
    Request.push(b' ');
    assert_eq!(
        DeviceHello::Decode(&Request).unwrap_err(),
        "Device.HelloLimit"
    );
    let mut Proof = Bytes(&Fixture["Proof"]);
    Proof.resize(LimitDeviceHelloProofBytes as usize, b' ');
    DeviceHelloProof::Decode(&Proof).unwrap();
    Proof.push(b' ');
    assert_eq!(
        DeviceHelloProof::Decode(&Proof).unwrap_err(),
        "Device.HelloLimit"
    );
    assert_eq!(ClassifyFault("Device.HelloLimit"), FaultClass::Limit);
}
