use ArmillaryProtocol::{DeviceCaller, DeviceRoutes, HttpRoutes};

#[test]
fn OnlyExistingDeviceOperationsAreShared() {
    assert_eq!(DeviceRoutes.len(), 13);
    for Entry in DeviceRoutes {
        let Shared = HttpRoutes
            .iter()
            .find(|Row| Row.Operation == Entry.Http.Operation);
        match Entry.Caller {
            DeviceCaller::Carrier | DeviceCaller::Hello => assert!(Shared.is_none()),
            _ => {
                let Route = Shared.expect("Missing shared operation");
                assert_eq!(
                    (Route.Method, Route.Path),
                    (Entry.Http.Method, Entry.Http.Path)
                );
                assert_eq!(Route.Scope, Entry.Http.Scope);
            }
        }
    }
}

#[test]
fn DeviceListenerDoesNotAdmitOperatorCalls() {
    for Name in [
        "ListDevices",
        "OpenShell",
        "ListShells",
        "OperateShell",
        "UpdateDevice",
        "RevokeDevice",
        "SetDevicePrograms",
        "DeleteDevice",
        "UnmountFolder",
        "MountFolder",
        "ListTransfers",
        "GetTransfer",
    ] {
        assert!(HttpRoutes.iter().any(|Route| Route.Operation == Name));
        assert!(
            !DeviceRoutes
                .iter()
                .any(|Route| Route.Http.Operation == Name)
        );
    }
}
