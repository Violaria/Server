//! Exercise both HTTP routers in memory. The only external component
//! substituted here is the manager that confirms the VM identity.
use crate::Service;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, HostExtensions};
use ArmillaryServerPorts::Sandboxes::{Confirmation, Enrollment, Inventory, Policy};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
    response::Response,
};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::time::{Duration, Instant, timeout};
use tower::ServiceExt;

#[derive(Default)]
struct Pin(Mutex<Option<Confirmation>>);
impl Policy for Pin {
    fn Confirmed(&self, Id: &str) -> Option<Confirmation> {
        assert_eq!(Id, "lab");
        self.0.lock().unwrap().clone()
    }
}
struct Manager(Arc<Pin>);
#[async_trait::async_trait]
impl Inventory for Manager {
    async fn Inspect(&self, _: &str, _: &str) -> ArmillaryServerPorts::Result<SandboxInspected> {
        Ok(SandboxInspected {
            Kind: "Inspected".into(),
            SandboxId: "lab".into(),
            Identity: self.0.Confirmed("lab").unwrap().Target,
            ReadyForProbe: true,
        })
    }
}

async fn Send(App: &Router, Path: &str, Key: &str, Data: Option<Value>) -> Response {
    let mut Request = Request::builder()
        .uri(Path)
        .header("Authorization", format!("Bearer {Key}"))
        .header(ProtocolHeader, CurrentProtocolVersion)
        .header("DeviceChannel", "Dedicated");
    let Body = match Data {
        Some(Data) => {
            Request = Request
                .method("POST")
                .header("Content-Type", "application/json");
            Body::from(Data.to_string())
        }
        None => Body::empty(),
    };
    App.clone()
        .oneshot(Request.body(Body).unwrap())
        .await
        .unwrap()
}

async fn Post<T: serde::de::DeserializeOwned>(
    App: &Router,
    Path: &str,
    Key: &str,
    Data: Value,
) -> T {
    let Response = Send(App, Path, Key, Some(Data)).await;
    assert!(Response.status().is_success(), "{}", Response.status());
    serde_json::from_slice(&to_bytes(Response.into_body(), 65536).await.unwrap()).unwrap()
}

#[tokio::test]
async fn OnlyTheDedicatedRouterCanAnswerASandboxProbe() {
    let Root = tempfile::tempdir().unwrap();
    let Policy = Arc::new(Pin::default());
    let Config = serde_json::from_value(json!({"Bind":"127.0.0.1:0","AllowLan":false,
        "DataDir":Root.path().join("data"),"BrowserKeyFile":Root.path().join("browser.key")}))
    .unwrap();
    let Service = Service::NewWithExtensions(
        Config,
        HostExtensions {
            SandboxEnrollment: Some(Enrollment {
                Policy: Policy.clone(),
                Manager: Arc::new(Manager(Policy.clone())),
            }),
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let Host = &Service.Host;
    let Public = Service.Router().unwrap();
    let Dedicated = super::DeviceRouter(&Service, 5).unwrap();
    let Access: PrincipalAccess = serde_json::from_value(json!({
        "Scopes":["Devices:Join","Devices:Connect"],
        "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}
    }))
    .unwrap();
    Host.Identity
        .CreatePrincipal(
            &Caller::LocalOwner,
            PrincipalCreate {
                Id: "Guest".into(),
                Name: "Guest".into(),
                Access: Access.clone(),
            },
        )
        .await
        .unwrap();
    let Operator = Host
        .Identity
        .CreateKey(
            &Caller::LocalOwner,
            "Guest",
            KeyCreate {
                Name: "join".into(),
                Access,
                ExpiresAt: None,
            },
        )
        .await
        .unwrap();
    let Issuer = Host
        .Identity
        .Authenticate(&Operator.Secret)
        .await
        .unwrap()
        .0;
    let Pair = Host
        .Workspace
        .IssueDevicePairing(
            &Issuer,
            DevicePairingIssue {
                Purpose: DevicePairingPurpose::New,
                Rejoin: None,
            },
            60,
        )
        .await
        .unwrap();
    let Joined: DeviceJoined = Post(
        &Dedicated,
        "/Api/V3/Devices",
        &Pair.Credential,
        json!({"Name":"Sandbox","Platform":"Linux"}),
    )
    .await;
    let Device = Joined.Device.Id;
    let Key = Joined.Credential.unwrap();
    let Path = format!("/Api/V3/Devices/{Device}");
    let Folder: Folder = Post(
        &Dedicated,
        &format!("{Path}/Folders"),
        &Key,
        json!({"Path":"/work"}),
    )
    .await;
    *Policy.0.lock().unwrap() = Some(Confirmation {
        PairingId: Some(Pair.PairingId),
        Target: SandboxIdentity {
            ManagerId: "manager".into(),
            InstanceId: "vm".into(),
            Generation: 1,
            PrincipalId: "Guest".into(),
            DeviceId: Device,
            KeyId: ArmillaryServerPorts::Principals::ParseKey(&Key)
                .unwrap()
                .0
                .into(),
            FolderId: Folder.Id,
            TemplateDigest: "a".repeat(64),
        },
        Operator: "Admin".into(),
        Deadline: Instant::now() + Duration::from_secs(15),
        Grants: vec![SandboxGrant {
            PrincipalId: Caller::LocalOwner.Owner().into(),
            Abilities: vec![SandboxAbility::Use],
        }],
    });
    let Stream = Send(&Dedicated, &format!("{Path}/Calls"), &Key, None).await;
    assert!(Stream.status().is_success());
    let mut Events = Stream.into_body().into_data_stream();
    let Probe = Host.CheckSandboxUse(&Caller::LocalOwner, "lab");
    let Reply = async {
        let Frame = timeout(Duration::from_secs(3), Events.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Text = std::str::from_utf8(&Frame).unwrap();
        let Data = Text
            .lines()
            .find_map(|Line| Line.strip_prefix("data:"))
            .unwrap();
        let Call: DeviceCall = serde_json::from_str(Data.trim()).unwrap();
        assert_eq!(Call.Kind, DeviceCallKind::Describe);
        assert_eq!(Call.Path.as_deref(), Some("/work"));
        let Route = format!("{Path}/Calls/{}/Reply?DeviceChannel=Dedicated", Call.Id);
        let Body = json!({"Context":{}});
        let Refused = Send(&Public, &Route, &Key, Some(Body.clone())).await;
        assert_eq!(Refused.status().as_u16(), 409);
        let Error: Value =
            serde_json::from_slice(&to_bytes(Refused.into_body(), 65536).await.unwrap()).unwrap();
        assert_eq!(Error["Error"]["Code"], "Device.CallEnded");
        let _: Value = Post(&Dedicated, &Route, &Key, Body).await;
    };
    let (Result, ()) = tokio::join!(Probe, Reply);
    Result.unwrap();
}
