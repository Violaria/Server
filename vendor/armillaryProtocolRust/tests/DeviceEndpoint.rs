use ArmillaryProtocol::*;
use serde_json::json;

#[test]
fn AddressesPreservePortsAndNeverGuessProxyMode() {
    for (Text, Host, Port, Carrier) in [
        (
            "192.168.10.100:8643",
            "192.168.10.100",
            8643,
            DeviceCarrier::Tcp,
        ),
        (
            "203.0.113.10:18643",
            "203.0.113.10",
            18643,
            DeviceCarrier::Tcp,
        ),
        (
            "[2001:db8::10]:8643",
            "2001:db8::10",
            8643,
            DeviceCarrier::Tcp,
        ),
        ("https://[::1]/", "::1", 443, DeviceCarrier::Tcp),
        (
            "home.example:10000",
            "home.example",
            10000,
            DeviceCarrier::Tcp,
        ),
        (
            "DEVICES.example",
            "devices.example",
            443,
            DeviceCarrier::Tcp,
        ),
        (
            "wss://Devices.Example/",
            "devices.example",
            443,
            DeviceCarrier::WebSocket,
        ),
    ] {
        assert_eq!(
            DeviceEndpointAddress::Parse(Text).unwrap(),
            DeviceEndpointAddress {
                Host: Host.into(),
                Port,
                Carrier
            }
        );
    }
}

#[test]
fn RejectAmbiguousAuthorityAndUrlRepair() {
    for Text in [
        "",
        " ",
        "http://a",
        "ws://a",
        "ftp://a",
        "//a",
        "a:",
        "a:0",
        "a:01",
        "a:65536",
        "a:+443",
        "a:-1",
        "a:1:2",
        "a#b",
        "a?",
        "a//",
        "a/x",
        "a\\b",
        "a\n",
        "a%20",
        "a@b",
        "user:p@a",
        "::1",
        "[::1]foo",
        "[127.0.0.1]",
        "[fe80::1%en1]",
        "[::1]:",
        "-a",
        "x..y",
        "a-.b",
        "a.",
        "127.1",
        "127.0.0.01",
        "256.0.0.1",
        "0X7F000001",
        "2130706433",
        "a。b",
        &"a".repeat(64),
    ] {
        assert_eq!(
            DeviceEndpointAddress::Parse(Text),
            Err("Device.InvalidEndpoint"),
            "{Text:?}"
        );
    }
}

#[test]
fn NoCrossPurposeOrRetargetedJoin() {
    for Bad in [
        json!({"Purpose":"New","Rejoin":"x"}),
        json!({"Purpose":"Rejoin"}),
        json!({"Purpose":"Rejoin","Rejoin":""}),
        json!({"Purpose":"New","PrincipalId":"p"}),
    ] {
        assert!(ValidateDocument("DevicePairingIssue", &Bad).is_err());
    }
    let mut Join: DeviceJoin =
        serde_json::from_value(json!({"Name":"test","Platform":"Linux"})).unwrap();
    let New = DevicePairingIssue {
        Purpose: DevicePairingPurpose::New,
        Rejoin: None,
    };
    let Rejoin = DevicePairingIssue {
        Purpose: DevicePairingPurpose::Rejoin,
        Rejoin: Some("known".into()),
    };
    assert!(New.Allows(&Join));
    assert!(!Rejoin.Allows(&Join));
    Join.Rejoin = Some("other".into());
    assert!(!New.Allows(&Join));
    assert!(!Rejoin.Allows(&Join));
    Join.Rejoin = Rejoin.Rejoin.clone();
    assert!(Rejoin.Allows(&Join));
    assert!(
        serde_json::from_str::<DevicePairingIssue>(r#"{"Purpose":"New","Purpose":"Rejoin"}"#)
            .is_err()
    );
}

#[test]
fn SecretsNeverAppearInDebug() {
    let Issued = DevicePairingIssued {
        PairingId: "a".repeat(16),
        HostId: "12345678-1234-1234-1234-123456789012".into(),
        Target: DevicePairingIssue {
            Purpose: DevicePairingPurpose::New,
            Rejoin: None,
        },
        ExpiresAt: "2030-01-01T00:00:00Z".into(),
        Credential: format!("arm_pair_{}_{}", "a".repeat(16), "b".repeat(64)),
    };
    ValidateDocument(
        "DevicePairingIssued",
        &serde_json::to_value(&Issued).unwrap(),
    )
    .unwrap();
    assert_eq!(format!("{Issued:?}"), "DevicePairingIssued { [redacted] }");
}

#[test]
fn SavedTrustCannotTurnOffDirectDnsChecks() {
    let mut Profile = DeviceEndpointProfile {
        Address: DeviceEndpointAddress::Parse("devices.example").unwrap(),
        Trust: DeviceEndpointTrust {
            HostId: "12345678-1234-1234-1234-123456789012".into(),
            Ed25519: "a".repeat(64),
            MlDsa65: "b".repeat(3904),
            SpkiSha256: None,
        },
    };
    Profile.Validate().unwrap();
    Profile.Trust.SpkiSha256 = Some("f".repeat(64));
    assert!(Profile.Validate().is_err());
    Profile.Address.Carrier = DeviceCarrier::WebSocket;
    Profile.Validate().unwrap();
    Profile.Address = DeviceEndpointAddress::Parse("192.168.10.100:8643").unwrap();
    Profile.Validate().unwrap();
    Profile.Address.Host = "127.1".into();
    assert!(Profile.Validate().is_err());
    Profile.Address.Host = "192.168.10.100".into();
    Profile.Trust.MlDsa65.pop();
    assert!(Profile.Validate().is_err());
}

#[test]
fn WebSocketIsAnExplicitListenerOptIn() {
    let mut Value = json!({"Bind":"127.0.0.1:8643","CertificateChain":"/srv/chain.pem",
        "PrivateKeyRef":"tls.key","IdentityRef":"host.keys","PairingSeconds":300,
        "PairingAttemptsPerMinute":10});
    for Switch in [None, Some(false), Some(true)] {
        if let Some(Flag) = Switch {
            Value["AllowWebSocket"] = json!(Flag);
        }
        ValidateDocument("DeviceEndpointConfig", &Value).unwrap();
        let Config: DeviceEndpointConfig = serde_json::from_value(Value.clone()).unwrap();
        assert_eq!(Config.AllowWebSocket, Switch);
    }
    Value["AllowWebSocket"] = json!("true");
    assert!(ValidateDocument("DeviceEndpointConfig", &Value).is_err());
}
