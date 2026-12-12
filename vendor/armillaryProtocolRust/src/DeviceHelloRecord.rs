//! Canonical signing input. TLS binding bytes never enter a wire DTO.
use crate::{
    CurrentProtocolVersion, DeviceHello, DeviceHelloProof, DeviceHost, DeviceTransportAlpn,
    DeviceTransportKeyExchange, DeviceTransportProofPurpose, DeviceTransportRole,
    LimitDeviceBindingBytes, LimitDeviceHelloBytes, LimitDeviceHelloProofBytes, ValidateDocument,
};

/// Decode a single bounded JSON object before a map can discard duplicate keys.
fn Decode<T: serde::de::DeserializeOwned + serde::Serialize>(
    Bytes: &[u8],
    Limit: u64,
    Name: &'static str,
) -> Result<T, &'static str> {
    if Bytes.len() as u64 > Limit {
        return Err("Device.HelloLimit");
    }
    let Value: T = serde_json::from_slice(Bytes).map_err(|_| "Device.InvalidHello")?;
    Validate(Name, &Value)?;
    Ok(Value)
}

fn Validate(Name: &str, Value: &impl serde::Serialize) -> Result<(), &'static str> {
    let Json = serde_json::to_value(Value).map_err(|_| "Device.InvalidHello")?;
    ValidateDocument(Name, &Json).map_err(|_| "Device.InvalidHello")
}

impl DeviceHelloProof {
    /// Parsing alone neither authenticates the Host nor verifies a signature.
    pub fn Decode(Bytes: &[u8]) -> Result<Self, &'static str> {
        Decode(Bytes, LimitDeviceHelloProofBytes, "DeviceHelloProof")
    }
}

impl DeviceHello {
    pub fn Decode(Bytes: &[u8]) -> Result<Self, &'static str> {
        Decode(Bytes, LimitDeviceHelloBytes, "DeviceHello")
    }

    /// Both signatures cover exactly these bytes. The caller supplies the
    /// binding from the current device TLS connection, never a proxy header.
    pub fn SigningInput(
        &self,
        Host: &DeviceHost,
        Binding: &[u8; LimitDeviceBindingBytes as usize],
    ) -> Result<Vec<u8>, &'static str> {
        Validate("DeviceHello", self)?;
        Validate("DeviceHost", Host)?;
        let mut Record = Vec::new();
        for Field in [
            DeviceTransportProofPurpose.as_bytes(),
            DeviceTransportRole.as_bytes(),
            DeviceTransportAlpn.as_bytes(),
            CurrentProtocolVersion.as_bytes(),
            DeviceTransportKeyExchange.as_bytes(),
            self.Challenge.as_bytes(),
            &self.Capabilities.to_be_bytes(),
            Host.HostId.as_bytes(),
            &Host.Capabilities.to_be_bytes(),
            Binding.as_slice(),
        ] {
            let Length = u16::try_from(Field.len()).map_err(|_| "Device.HelloLimit")?;
            Record.extend_from_slice(&Length.to_be_bytes());
            Record.extend_from_slice(Field);
        }
        Ok(Record)
    }
}
