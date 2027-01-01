//! Screen inventory stays on the authenticated management channel. A driver
//! selection cannot grant a device, change an application grant or claim a lease.
use super::*;
use ArmillaryProtocol::{
    ScreenCatalog, ScreenConfiguration, ScreenDirectory, ScreenProbe, ScreenScan,
};
use ArmillaryServerPorts::Screen::{ValidateCatalog, ValidateConfiguration};

impl WorkspaceService {
    pub async fn ScanScreens(&self, Caller: &Caller, Scan: ScreenScan) -> Result<ScreenDirectory> {
        Caller.RequireScope(&Scope::PhonesRead)?;
        Caller.RequireScope(&Scope::PhonesManage)?;
        Caller.Require(Resource::Phones, &Scan.TargetId, Missing)?;
        if !AllPhones(Caller) {
            return Err(Denied());
        }
        let Resource = self.PhoneResource(Caller, &Scan.TargetId).await?;
        if Resource.BindingRevision != Scan.BindingRevision || Resource.Binding != "Active" {
            return Err(Stale());
        }
        let Endpoint = self
            .Store
            .PhoneEndpoint(Caller.Owner(), &Scan.TargetId, false)
            .await?
            .ok_or_else(Lost)?;
        let Id = Id();
        let Arguments = json!(ScreenProbe {
            Device: Endpoint.Device.clone(),
            Registration: Endpoint.Report.Registration.clone(),
            DeadlineMs: chrono::Utc::now().timestamp_millis() as u64 + 15_000
        });
        ValidateDocument("ScreenProbe", &Arguments).map_err(|_| Denied())?;
        let Call = Mobile::Request::Call(ToolCall {
            Id: Id.clone(),
            Name: "ScreenInventory".into(),
            Arguments,
        });
        let Outcome::Reply(Reply) = Send(&self.Store, &self.Shutdown, &Endpoint.Device, Call).await
        else {
            return Err(Lost());
        };
        let Body = Reply
            .Result
            .filter(|R| {
                Reply.Fault.is_none() && R.CallId == Id && R.Name == "ScreenInventory" && !R.IsError
            })
            .ok_or_else(Lost)?
            .Content;
        let Catalog = Catalog(Body)?;
        let Current = self.PhoneResource(Caller, &Scan.TargetId).await?;
        if Current.BindingRevision != Scan.BindingRevision
            || Current.Binding != "Active"
            || Current.Device != Endpoint.Device
        {
            return Err(Stale());
        }
        let Configuration = self
            .Store
            .ScreenConfiguration(Caller.Owner(), &Scan.TargetId, Scan.BindingRevision)
            .await?;
        Ok(ScreenDirectory {
            Catalog,
            Configuration,
        })
    }
    pub async fn ConfigureScreen(
        &self,
        Caller: &Caller,
        Config: ScreenConfiguration,
    ) -> Result<ScreenConfiguration> {
        let Scan = ScreenScan {
            TargetId: Config.TargetId.clone(),
            BindingRevision: Config.BindingRevision,
        };
        let Directory = self.ScanScreens(Caller, Scan).await?;
        ValidateConfiguration(&Directory.Catalog, &Config).map_err(|_| Stale())?;
        self.Store.ConfigureScreen(Caller.Owner(), Config).await
    }
}

use ArmillaryProtocol::{
    DeviceCall, DeviceCallKind, ScreenAssignment, ScreenCapture, ScreenPicture, ScreenRead,
};
impl WorkspaceService {
    fn ScreenAccess(&self, Caller: &Caller) -> Result<()> {
        Caller.RequireScope(&Scope::DevicesJoin)?;
        if !self.CanManageScreens(Caller) {
            return Err(Denied());
        }
        Ok(())
    }
    async fn ScreenProbe(&self, Caller: &Caller, Device: &str) -> Result<ScreenProbe> {
        self.ScreenAccess(Caller)?;
        Ok(ScreenProbe {
            Device: Device.to_owned(),
            Registration: self
                .Store
                .ScreenRegistration(Caller.Owner(), Device)
                .await?,
            DeadlineMs: chrono::Utc::now().timestamp_millis() as u64 + 3000,
        })
    }
    async fn DeviceScreenCall(
        &self,
        Caller: &Caller,
        Probe: &ScreenProbe,
        Name: &str,
        Arguments: serde_json::Value,
    ) -> Result<serde_json::Value> {
        let Id = Id();
        let Call = DeviceCall {
            Id: Id.clone(),
            Kind: DeviceCallKind::Screen,
            Path: None,
            Preview: None,
            Project: None,
            Call: Some(ToolCall {
                Id: Id.clone(),
                Name: Name.to_owned(),
                Arguments,
            }),
        };
        let Folders::Outcome::Reply(Reply) =
            self.Folders.Run(&self.Shutdown, &Probe.Device, Call).await
        else {
            return Err(Lost());
        };
        if let Some(Error) = &Reply.Fault {
            return Err(Unavailable(Error));
        }
        let Response = Reply
            .Result
            .filter(|Result| {
                Reply.Fault.is_none()
                    && Result.CallId == Id
                    && Result.Name == Name
                    && !Result.IsError
                    && Result.Artifacts.is_empty()
            })
            .ok_or_else(Lost)?;
        if self
            .Store
            .ScreenRegistration(Caller.Owner(), &Probe.Device)
            .await?
            != Probe.Registration
        {
            return Err(Stale());
        }
        Ok(Response.Content)
    }
    async fn Inventory(&self, Caller: &Caller, Probe: &ScreenProbe) -> Result<ScreenCatalog> {
        let Body = self
            .DeviceScreenCall(Caller, Probe, "ScreenInventory", json!(Probe))
            .await?;
        Catalog(Body)
    }
    pub async fn DiscoverScreens(&self, Caller: &Caller, Device: &str) -> Result<ScreenCatalog> {
        let Probe = self.ScreenProbe(Caller, Device).await?;
        self.Inventory(Caller, &Probe).await
    }
    pub async fn AssignScreen(
        &self,
        Caller: &Caller,
        Target: ScreenAssignment,
    ) -> Result<ScreenAssignment> {
        let Probe = self.ScreenProbe(Caller, &Target.NodeId).await?;
        let Inventory = self.Inventory(Caller, &Probe).await?;
        ValidateConfiguration(&Inventory, &Target.Configuration).map_err(|_| Stale())?;
        self.Store
            .AssignScreen(Caller.Owner(), Target, &Probe.Registration)
            .await
    }
    pub async fn ReadScreenFrame(
        &self,
        Caller: &Caller,
        Read: &ScreenRead,
    ) -> Result<ScreenPicture> {
        self.ScreenAccess(Caller)?;
        Caller.RequireScope(&Scope::PhonesControl)?;
        Caller.RequireScope(&Scope::ApprovalsWrite)?;
        let Target = self.Store.ScreenAssignment(Caller.Owner(), Read).await?;
        let Probe = self.ScreenProbe(Caller, &Target.NodeId).await?;
        let Arguments = json!(ScreenCapture {
            Probe: Probe.clone(),
            Configuration: Target.Configuration.clone()
        });
        let Reply = self
            .DeviceScreenCall(Caller, &Probe, "ScreenCapture", Arguments)
            .await?;
        ValidateDocument("ScreenPicture", &Reply).map_err(|_| Lost())?;
        if self.Store.ScreenAssignment(Caller.Owner(), Read).await? != Target {
            return Err(Stale());
        }
        serde_json::from_value(Reply).map_err(|_| Lost())
    }
}
// A node may only name one of the known missing capabilities. Its own text is
// never shown.
fn Unavailable(Error: &ArmillaryProtocol::DeviceFault) -> Fault {
    if Error.Code == "Phone.Stale" {
        return Stale();
    }
    let Cause = Error
        .Message
        .strip_prefix("Screen unavailable: ")
        .filter(|C| (1..=24).contains(&C.len()) && C.bytes().all(|B| B.is_ascii_alphabetic()));
    match Cause {
        Some(Cause) => Fault::New("Phone.Offline", format!("Screen unavailable: {Cause}"))
            .Param("Capability", Cause),
        None => Lost(),
    }
}
fn Catalog(Body: serde_json::Value) -> Result<ScreenCatalog> {
    ValidateDocument("ScreenCatalog", &Body).map_err(|_| Lost())?;
    let Catalog: ScreenCatalog = serde_json::from_value(Body).map_err(|_| Lost())?;
    ValidateCatalog(&Catalog).map_err(|_| Lost())?;
    Ok(Catalog)
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn OnlyABoundedCategoryLeavesTheNode() {
        let Read = |Code: &str, Message: &str| {
            Unavailable(&ArmillaryProtocol::DeviceFault {
                Code: Code.into(),
                Message: Message.into(),
                Unknown: None,
            })
        };
        assert_eq!(Read("Phone.Stale", "x").Code, "Phone.Stale");
        let Named = format!("{:?}", Read("Phone.Offline", "Screen unavailable: Timeout"));
        assert!(Named.contains("Timeout"));
        for Text in ["/dev/video0 is busy", "Screen unavailable: /dev/video0"] {
            let Hidden = Read("Phone.Offline", Text);
            assert_eq!(Hidden.Code, "Phone.Offline");
            assert!(!format!("{Hidden:?}").contains("video0"));
        }
    }
}
