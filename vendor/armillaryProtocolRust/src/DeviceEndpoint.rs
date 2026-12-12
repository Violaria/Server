//! Dedicated authorities are never interpreted as management URLs.
use crate::{
    DeviceCarrier, DeviceEndpointAddress, DeviceEndpointProfile, DeviceJoin, DevicePairingIssue,
    DevicePairingPurpose, ValidateDocument,
};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

const Invalid: &str = "Device.InvalidEndpoint";

fn Dns(Name: &str) -> bool {
    // Reject numeric last labels, including legacy URL IPv4 spellings.
    let Last = Name.rsplit('.').next().unwrap_or_default();
    Name.len() <= 253
        && !Last.bytes().all(|B| B.is_ascii_digit())
        && !Last
            .strip_prefix("0x")
            .is_some_and(|S| S.bytes().all(|B| B.is_ascii_hexdigit()))
        && Name.split('.').all(|Label| {
            (1..=63).contains(&Label.len())
                && !Label.starts_with('-')
                && !Label.ends_with('-')
                && Label
                    .bytes()
                    .all(|B| B.is_ascii_alphanumeric() || B == b'-')
        })
}

impl DeviceEndpointAddress {
    /// Accept only a root authority. No escaping, userinfo, URL repair or DNS lookup.
    pub fn Parse(Input: &str) -> Result<Self, &'static str> {
        if !Input.is_ascii() || Input.len() > 268 {
            return Err(Invalid);
        }
        let Lower = Input.to_ascii_lowercase();
        let (Carrier, Authority) = match Lower.split_once("://") {
            Some(("wss", A)) => (DeviceCarrier::WebSocket, A),
            Some(("https", A)) => (DeviceCarrier::Tcp, A),
            None => (DeviceCarrier::Tcp, Lower.as_str()),
            _ => return Err(Invalid),
        };
        let Authority = Authority.strip_suffix('/').unwrap_or(Authority);
        let (Host, Port) = if let Some(Rest) = Authority.strip_prefix('[') {
            let (Ip, Suffix) = Rest.split_once(']').ok_or(Invalid)?;
            let Ip = Ip.parse::<Ipv6Addr>().map_err(|_| Invalid)?;
            let Port = if Suffix.is_empty() {
                None
            } else {
                Some(Suffix.strip_prefix(':').ok_or(Invalid)?)
            };
            (Ip.to_string(), Port)
        } else {
            let (Name, Port) = Authority
                .split_once(':')
                .map_or((Authority, None), |(H, P)| (H, Some(P)));
            if Name.parse::<Ipv4Addr>().is_err() && !Dns(Name) {
                return Err(Invalid);
            }
            (Name.to_owned(), Port)
        };
        let Port = match Port {
            None => 443,
            Some(P)
                if P.len() <= 5 && !P.starts_with('0') && P.bytes().all(|B| B.is_ascii_digit()) =>
            {
                P.parse::<u16>().map_err(|_| Invalid)?
            }
            _ => return Err(Invalid),
        };
        Ok(Self {
            Carrier,
            Host,
            Port: Port.into(),
        })
    }
}

impl DeviceEndpointProfile {
    /// Validate a persisted profile again before dialing. Pins are only for
    /// an explicit IP or the inner TLS connection through a verified proxy.
    pub fn Validate(&self) -> Result<(), &'static str> {
        let Json = serde_json::to_value(self).map_err(|_| Invalid)?;
        ValidateDocument("DeviceEndpointProfile", &Json).map_err(|_| Invalid)?;
        let Host = &self.Address.Host;
        let Ip = Host.parse::<IpAddr>().ok();
        if Host != &Host.to_ascii_lowercase()
            || Ip.map_or_else(|| !Dns(Host), |Ip| Ip.to_string() != *Host)
            || (self.Address.Carrier == DeviceCarrier::Tcp
                && Ip.is_none()
                && self.Trust.SpkiSha256.is_some())
        {
            return Err(Invalid);
        }
        Ok(())
    }
}

impl DevicePairingIssue {
    /// Existence, ownership and issuer authority are checked in the Host transaction.
    pub fn Allows(&self, Join: &DeviceJoin) -> bool {
        match self.Purpose {
            DevicePairingPurpose::New => self.Rejoin.is_none() && Join.Rejoin.is_none(),
            DevicePairingPurpose::Rejoin => self
                .Rejoin
                .as_ref()
                .is_some_and(|Id| !Id.is_empty() && Join.Rejoin.as_ref() == Some(Id)),
        }
    }
}
