use ArmillaryProtocol::*;
use ArmillaryStore::{DeviceCredential, Store};

async fn Connect(Dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(Dir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap()
}

fn Joining(Name: &str, Rejoin: Option<&str>) -> DeviceJoin {
    serde_json::from_value(serde_json::json!({"Name":Name,"Platform":"Windows","Rejoin":Rejoin}))
        .unwrap()
}

/// Joins a device without a credential and returns its ID.
async fn Join(Store: &Store, Principal: &str, Name: &str) -> String {
    Store
        .JoinDevice(Principal, &Joining(Name, None), None, 90)
        .await
        .unwrap()
}

async fn Names(Store: &Store, Principal: &str) -> Vec<(String, String)> {
    Store
        .Devices(Principal)
        .await
        .unwrap()
        .into_iter()
        .map(|View| (View.Id, View.Name))
        .collect()
}

async fn Numbers(Store: &Store, Principal: &str) -> Vec<(String, u64)> {
    Store
        .Devices(Principal)
        .await
        .unwrap()
        .into_iter()
        .map(|View| (View.Name, View.Number))
        .collect()
}

fn Access() -> PrincipalAccess {
    serde_json::from_value(serde_json::json!({"Scopes":["Devices:Connect"],"Grants":{"Models":{"Kind":"Ids","Ids":[]},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}})).unwrap()
}

#[tokio::test]
async fn JoiningNamesAndNumbersADeviceAndRejoiningKeepsThem() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let A = Join(&Store, "p", "DESKTOP").await;
    let B = Join(&Store, "p", "DESKTOP").await;
    let C = Join(&Store, "p", "DESKTOP").await;
    // Another principal names and numbers its own devices.
    let D = Join(&Store, "q", "DESKTOP").await;
    assert_eq!(
        Numbers(&Store, "p").await,
        [("DESKTOP", 1), ("DESKTOP-2", 2), ("DESKTOP-3", 3)]
            .map(|(Name, Number)| (Name.into(), Number))
    );
    assert_eq!(Numbers(&Store, "q").await, [("DESKTOP".into(), 1)]);
    // The Host makes the IDs; an ID the client names is not taken.
    assert!(![&A, &B, &C, &D].contains(&&"made-up".to_string()));
    let Fresh = Store
        .JoinDevice("p", &Joining("LAPTOP", Some("made-up")), None, 90)
        .await
        .unwrap();
    assert_ne!(Fresh, "made-up");
    // Rejoining with a device of another principal joins a new device.
    let Other = Store
        .JoinDevice("q", &Joining("DESKTOP", Some(&A)), None, 90)
        .await
        .unwrap();
    assert_ne!(Other, A);

    Store
        .UpdateDevice(&A, Some("书房"), Some(&DeviceIcon::Laptop))
        .await
        .unwrap();
    Store
        .OpenFolder(
            "folder.a",
            &A,
            "D:\\Workspace",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    let Again = Store
        .JoinDevice("p", &Joining("DESKTOP", Some(&A)), None, 90)
        .await
        .unwrap();
    assert_eq!(Again, A);
    let View = Store
        .Devices("p")
        .await
        .unwrap()
        .into_iter()
        .find(|View| View.Id == A)
        .unwrap();
    assert_eq!((View.Name.as_str(), View.Number), ("书房", 1));
    // Rejoining keeps the icon its operator chose.
    assert_eq!(View.Icon, Some(DeviceIcon::Laptop));
    assert_eq!(View.Folders.len(), 1);

    // A name another device of the principal has is refused.
    let Taken = Store
        .UpdateDevice(&B, Some("书房"), Some(&DeviceIcon::Server))
        .await
        .unwrap_err();
    assert_eq!(Taken.Code, "Device.NameTaken");
    // Nothing of a refused change is kept.
    let Kept = Store
        .Devices("p")
        .await
        .unwrap()
        .into_iter()
        .find(|View| View.Id == B)
        .unwrap();
    assert_eq!(Kept.Icon, None);
    Store
        .UpdateDevice(&B, None, Some(&DeviceIcon::SingleBoard))
        .await
        .unwrap();
    // A deleted device's number is not given again.
    Store.DeleteDevice(&C).await.unwrap();
    Join(&Store, "p", "TABLET").await;
    assert_eq!(
        Numbers(&Store, "p").await.last().unwrap(),
        &("TABLET".into(), 5)
    );
    assert!(Names(&Store, "p").await.iter().all(|(Id, _)| Id != &C));
    Store.Close().await;
}

#[tokio::test]
async fn ACredentialIsRevokedOnRejoiningRevokingAndDeleting() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Pool = Connect(Dir.path()).await;
    sqlx::query("INSERT INTO Principals(Id,Name,Status,Access) VALUES('p','p','Active',?)")
        .bind(serde_json::to_string(&Access()).unwrap())
        .execute(&Pool)
        .await
        .unwrap();
    let Access = Access();
    let Credential = |KeyId: &'static str| DeviceCredential {
        KeyId,
        Verifier: "verifier",
        Access: &Access,
    };
    let Id = Store
        .JoinDevice(
            "p",
            &Joining("WORKSTATION", None),
            Some(Credential("aaaaaaaaaaaa")),
            90,
        )
        .await
        .unwrap();
    let Standing = Store.DeviceStanding(&Id).await.unwrap().unwrap();
    assert_eq!(Standing.KeyId.as_deref(), Some("aaaaaaaaaaaa"));
    assert_eq!(Standing.Membership, DeviceMembership::Active);
    let Key = Store.StoredKey("aaaaaaaaaaaa").await.unwrap().unwrap().Key;
    assert_eq!(Key.DeviceId.as_deref(), Some(Id.as_str()));
    assert_eq!(Key.Status, KeyStatus::Active);

    // Rejoining revokes the earlier credential.
    Store
        .JoinDevice(
            "p",
            &Joining("WORKSTATION", Some(&Id)),
            Some(Credential("bbbbbbbbbbbb")),
            90,
        )
        .await
        .unwrap();
    let Status = |KeyId: &'static str| {
        let Store = Store.clone();
        async move { Store.StoredKey(KeyId).await.unwrap().unwrap().Key.Status }
    };
    assert_eq!(Status("aaaaaaaaaaaa").await, KeyStatus::Revoked);
    assert_eq!(Status("bbbbbbbbbbbb").await, KeyStatus::Active);

    // A credential revoked as a key leaves its device revoked.
    sqlx::query(
        "UPDATE PrincipalKeys SET RevokedAt='2026-12-12T00:00:00.000Z' WHERE KeyId='bbbbbbbbbbbb'",
    )
    .execute(&Pool)
    .await
    .unwrap();
    assert_eq!(
        Store.DeviceStanding(&Id).await.unwrap().unwrap().Membership,
        DeviceMembership::Revoked
    );
    Store.RevokeDevice(&Id).await.unwrap();
    assert_eq!(Status("bbbbbbbbbbbb").await, KeyStatus::Revoked);
    let Standing = Store.DeviceStanding(&Id).await.unwrap().unwrap();
    assert_eq!(Standing.Membership, DeviceMembership::Revoked);
    // A revoked device joins again and is active.
    Store
        .JoinDevice(
            "p",
            &Joining("WORKSTATION", Some(&Id)),
            Some(Credential("cccccccccccc")),
            90,
        )
        .await
        .unwrap();
    assert_eq!(
        Store.DeviceStanding(&Id).await.unwrap().unwrap().Membership,
        DeviceMembership::Active
    );
    // A lease that ended leaves the device expired.
    sqlx::query("UPDATE Devices SET LeaseExpiresAt='2000-01-01T00:00:00.000Z' WHERE Id=?")
        .bind(&Id)
        .execute(&Pool)
        .await
        .unwrap();
    assert_eq!(
        Store.DeviceStanding(&Id).await.unwrap().unwrap().Membership,
        DeviceMembership::Expired
    );
    Store
        .RenewDeviceLease(&Id, &DevicePlatform::Windows, 90)
        .await
        .unwrap();
    assert_eq!(
        Store.DeviceStanding(&Id).await.unwrap().unwrap().Membership,
        DeviceMembership::Active
    );
    Store.DeleteDevice(&Id).await.unwrap();
    assert_eq!(Status("cccccccccccc").await, KeyStatus::Revoked);
    Pool.close().await;
    Store.Close().await;
}

#[tokio::test]
async fn AFolderWithoutSessionsIsForgottenAndOneWithSessionsIsInUse() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let DeviceId = Join(&Store, "p", "WORKSTATION").await;
    let DeviceId = DeviceId.as_str();
    Store
        .OpenFolder(
            "folder.used",
            DeviceId,
            "D:\\Workspace",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    Store
        .OpenFolder(
            "folder.spare",
            DeviceId,
            "D:\\Temp",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    let Pool = Connect(Dir.path()).await;
    sqlx::query("INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot) VALUES('s','Closed','folder.used','{}')")
        .execute(&Pool)
        .await
        .unwrap();
    let Counts = |Views: Vec<DeviceView>| {
        Views[0]
            .Folders
            .iter()
            .map(|Folder| (Folder.Path.clone(), Folder.Sessions))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        Counts(Store.Devices("p").await.unwrap()),
        [("D:\\Temp".into(), 0), ("D:\\Workspace".into(), 1)]
    );
    // A folder with Sessions is kept unmounted, and mounted again.
    assert!(Store.UnmountFolder(DeviceId, "folder.used").await.unwrap());
    assert_eq!(
        Store
            .Folder("folder.used")
            .await
            .unwrap()
            .unwrap()
            .Unmounted,
        Some(true)
    );
    assert!(
        Store
            .UnmountedFolders()
            .await
            .unwrap()
            .contains("folder.used")
    );
    let Mounted = Store
        .MountFolder(DeviceId, "folder.used")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Mounted.Unmounted, None);
    // A closed Session still keeps the device of its folder.
    let Kept = Store.DeleteDevice(DeviceId).await.unwrap_err();
    assert_eq!(Kept.Code, "Folder.InUse");
    // A folder of another device is not this device's to unmount; one
    // without Sessions is forgotten.
    assert!(!Store.UnmountFolder("b", "folder.spare").await.unwrap());
    assert!(Store.UnmountFolder(DeviceId, "folder.spare").await.unwrap());
    assert_eq!(
        Counts(Store.Devices("p").await.unwrap()),
        [("D:\\Workspace".into(), 1)]
    );
    assert!(Store.Folder("folder.spare").await.unwrap().is_none());
    // Opened again, the folder is recorded again.
    Store
        .OpenFolder(
            "folder.spare",
            DeviceId,
            "D:\\Temp",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    assert!(Store.Folder("folder.spare").await.unwrap().is_some());
    Pool.close().await;
    Store.Close().await;
}

#[tokio::test]
async fn SchemaStepNumbersDevicesThatShareANameAndKeepsNamesUnique() {
    let Dir = tempfile::tempdir().unwrap();
    // Build the original store so new migrations run once, in production order.
    std::fs::File::create(Dir.path().join("armillarium.sqlite3")).unwrap();
    let Pool = Connect(Dir.path()).await;
    sqlx::raw_sql(include_str!("../schema/Baseline.sql"))
        .execute(&Pool)
        .await
        .unwrap();
    sqlx::raw_sql(
        "INSERT INTO Computers(Id,PrincipalId,Name,Platform) VALUES
            ('a','p','DESKTOP','Linux'),('b','p','DESKTOP-2','Linux'),
            ('c','p','DESKTOP','Linux'),('d','q','DESKTOP','Linux');
        INSERT INTO Folders(Id,ComputerId,Path) VALUES ('folder.c','c','/work');
        INSERT INTO Principals(Id,Name,Status,Access) VALUES
            ('p','p','Active','{\"Scopes\":[\"Sessions:Read\",\"Sessions:Write\"],\"Grants\":{\"Models\":{\"Kind\":\"All\"},\"Recipes\":{\"Kind\":\"All\"},\"Workspaces\":{\"Kind\":\"All\"}}}'),
            ('r','r','Active','{\"Scopes\":[\"Models:Read\"],\"Grants\":{\"Models\":{\"Kind\":\"All\"},\"Recipes\":{\"Kind\":\"All\"},\"Workspaces\":{\"Kind\":\"All\"}}}');
        INSERT INTO PrincipalKeys(KeyId,PrincipalId,Name,Verifier,Access) VALUES
            ('kkkkkkkkkkkk','p','Workstation','v','{\"Scopes\":[\"Sessions:Write\"],\"Grants\":{\"Models\":{\"Kind\":\"All\"},\"Recipes\":{\"Kind\":\"All\"},\"Workspaces\":{\"Kind\":\"All\"}}}');
        PRAGMA user_version=36;",
    )
    .execute(&Pool)
    .await
    .unwrap();
    Pool.close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Named = |Pairs: &[(&str, &str)]| {
        Pairs
            .iter()
            .map(|(Id, Name)| (Id.to_string(), Name.to_string()))
            .collect::<Vec<_>>()
    };
    let mut Seen = Names(&Store, "p").await;
    Seen.sort();
    assert_eq!(
        Seen,
        Named(&[("a", "DESKTOP"), ("b", "DESKTOP-2"), ("c", "DESKTOP-3")])
    );
    assert_eq!(Names(&Store, "q").await, Named(&[("d", "DESKTOP")]));
    assert_eq!(
        Store
            .UpdateDevice("c", Some("DESKTOP"), None)
            .await
            .unwrap_err()
            .Code,
        "Device.NameTaken"
    );
    let Kept = Store.Folder("folder.c").await.unwrap().unwrap();
    assert_eq!(
        (Kept.DeviceId.as_str(), Kept.Device.as_str()),
        ("c", "DESKTOP-3")
    );
    // Step 43 numbers the devices in the order they were recorded, starts
    // their leases and lets principals and keys that open Sessions join devices.
    let mut Numbered = Numbers(&Store, "p").await;
    Numbered.sort();
    assert_eq!(
        Numbered,
        [("DESKTOP", 1), ("DESKTOP-2", 2), ("DESKTOP-3", 3)]
            .map(|(Name, Number)| (Name.into(), Number))
    );
    for View in Store.Devices("p").await.unwrap() {
        assert_eq!(View.Membership, DeviceMembership::Active);
        assert_eq!(View.Icon, None);
    }
    let Next = Join(&Store, "p", "LAPTOP").await;
    assert!(Numbers(&Store, "p").await.contains(&("LAPTOP".into(), 4)));
    assert_ne!(Next, "");
    let ScopesOf = |Principal: &'static str| {
        let Store = Store.clone();
        async move { Store.Principal(Principal).await.unwrap().Access.Scopes }
    };
    assert!(ScopesOf("p").await.contains(&Scope::DevicesJoin));
    assert!(ScopesOf("p").await.contains(&Scope::DevicesConnect));
    assert!(!ScopesOf("r").await.contains(&Scope::DevicesJoin));
    let Key = Store.StoredKey("kkkkkkkkkkkk").await.unwrap().unwrap().Key;
    assert_eq!(
        Key.Access.Scopes,
        [
            Scope::SessionsWrite,
            Scope::DevicesJoin,
            Scope::DevicesShell
        ]
    );
    Store.Close().await;
}

fn PhoneCapabilities(Registration: &str) -> DeviceCapabilities {
    serde_json::from_value(serde_json::json!({
        "Platform":"Linux","Gpus":[],"Programs":[],
        "Phones":[{"Registration":Registration,"Name":"Test","Kind":"Emulator","State":"Offline",
                   "Applications":[{"Package":"org.example.app","Actions":["Observe"]}]}]
    }))
    .unwrap()
}

#[tokio::test]
async fn PhoneIdentitiesBelongToOneNodeAndEnrollment() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Db = Connect(Dir.path()).await;
    sqlx::raw_sql(concat!(
        include_str!("../schema/rollback/69-ScreenTime.sql"),
        "\n",
        include_str!("../schema/rollback/68-ScreenInputs.sql"),
        "\n",
        include_str!("../schema/rollback/67-ApprovalReview.sql"),
        "\n",
        include_str!("../schema/rollback/66-DeviceScreens.sql"),
        "\n",
        include_str!("../schema/rollback/65-ScreenConfigurations.sql"),
        "\n",
        include_str!("../schema/rollback/64-MemoryEntryStates.sql"),
        "\n",
        include_str!("../schema/rollback/63-FolderUnmount.sql"),
        "\n",
        include_str!("../schema/rollback/62-AdministratorPhones.sql")
    ))
    .execute(&Db)
    .await
    .unwrap();
    sqlx::raw_sql(include_str!("../schema/rollback/61-Phones.sql"))
        .execute(&Db)
        .await
        .unwrap();
    let First = Join(&Store, "p", "node").await;
    let Other = Join(&Store, "q", "node").await;
    let Report = PhoneCapabilities("87654321-4321-4765-8765-123456789012");
    // Populate the pre-migration layout, which new device writes cannot produce.
    sqlx::query("UPDATE Devices SET Capabilities=?")
        .bind(serde_json::to_string(&Report).unwrap())
        .execute(&Db)
        .await
        .unwrap();
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Read = async |Owner: &str| {
        Store
            .PhoneResources(Owner)
            .await
            .unwrap()
            .remove(0)
            .Phone
            .PhoneId
    };
    let Old = Read("p").await;
    assert!(
        Store
            .OperatorPhone("p", &First, &Old)
            .await
            .unwrap()
            .is_none()
    );
    let (Calls, _Receiver) = tokio::sync::mpsc::channel(1);
    let Link = Store
        .ConnectMobile("p", &First, "node", Calls, Report.Phones.clone().unwrap())
        .unwrap();
    assert_ne!(Old, Read("q").await);
    assert!(
        Store
            .OperatorPhone("p", &First, &Old)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        Store
            .OperatorPhone("q", &First, &Old)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Store
            .OperatorPhone("q", &Other, &Old)
            .await
            .unwrap()
            .is_none()
    );
    Store
        .RecordCapabilities(&First, &Report, None)
        .await
        .unwrap();
    assert_eq!(Old, Read("p").await);
    let Rebuilt = PhoneCapabilities("87654321-4321-4765-8765-123456789013");
    Store
        .RecordCapabilities(&First, &Rebuilt, None)
        .await
        .unwrap();
    Link.Update(Rebuilt.Phones.clone().unwrap()).unwrap();
    assert_eq!(Old, Read("p").await);
    assert_eq!(
        Old,
        ArmillaryServerPorts::StableJson::Digest(&(
            "Phone",
            "p",
            &First,
            "87654321-4321-4765-8765-123456789012"
        ))
    );
    assert_eq!(
        Store.PhoneResources("p").await.unwrap()[0].Binding,
        "Unavailable"
    );
    assert!(
        sqlx::raw_sql(include_str!("../schema/rollback/61-Phones.sql"))
            .execute(&Db)
            .await
            .is_err()
    );
    assert!(
        Store
            .OperatorPhone("p", &First, &Old)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn ConflictingPhoneReportsDoNotReplaceThePreviousSet() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Node = Join(&Store, "p", "node").await;
    let mut Report = PhoneCapabilities("87654321-4321-4765-8765-123456789012");
    Store
        .RecordCapabilities(&Node, &Report, None)
        .await
        .unwrap();
    let Phones = Report.Phones.as_mut().unwrap();
    let (Calls, _Receiver) = tokio::sync::mpsc::channel(1);
    let Link = Store
        .ConnectMobile("p", &Node, "node", Calls, Phones.clone())
        .unwrap();
    let mut Other = Phones[0].clone();
    Other.Name = "Alias".into();
    Phones.push(Other);
    assert_eq!(
        Link.Update(Phones.clone()).unwrap_err().Code,
        "Phone.Duplicate"
    );
    let View = Store.Devices("p").await.unwrap().remove(0);
    assert!(View.Phones.is_none());
    assert!(Store.PhoneResources("p").await.unwrap().is_empty());
    let Db = Connect(Dir.path()).await;
    let Count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM Devices WHERE json_extract(Capabilities,'$.Phones') IS NOT NULL",
    )
    .fetch_one(&Db)
    .await
    .unwrap();
    assert_eq!(Count, 0);
    assert!(View.Capabilities.unwrap().Phones.is_none());
}

#[tokio::test]
async fn OnlyConfirmedBindingsSurviveReconnectionAndRetirement() {
    use ArmillaryStore::Phones::{Change, Stage};
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let A = String::from("A");
    let B = String::from("B");
    let (Calls, _Receiver) = tokio::sync::mpsc::channel(1);
    let mut Report = PhoneCapabilities("87654321-4321-4765-8765-123456789012");
    let Phone = &mut Report.Phones.as_mut().unwrap()[0];
    Phone.Trust = Some("a".repeat(64));
    Phone.State = PhoneState::Connected;
    Phone.ConnectionId = Some(ArmillaryServerPorts::Id());
    let Links = [&A, &B].map(|Node| {
        Store
            .ConnectMobile(
                "p",
                Node,
                Node,
                Calls.clone(),
                Report.Phones.clone().unwrap(),
            )
            .unwrap()
    });
    assert!(Store.Devices("p").await.unwrap().is_empty());
    assert!(Store.DiscoveryNodes("foreign").await.unwrap().is_empty());
    assert_eq!(Store.DiscoveryNodes("p").await.unwrap().len(), 2);
    let List = Store.PhoneCandidates("p").await.unwrap();
    assert_eq!(List.len(), 2);
    let Claim = Change {
        Request: "a",
        Token: Some(&List[0].Token),
        Target: None,
    };
    assert!(Store.BeginPhoneChange("foreign", &Claim).await.is_err());
    let Stage::Pending { Phone, Next, .. } = Store.BeginPhoneChange("p", &Claim).await.unwrap()
    else {
        panic!()
    };
    assert!(
        Store
            .BeginPhoneChange(
                "p",
                &Change {
                    Request: "race",
                    ..Claim
                }
            )
            .await
            .is_err()
    );
    let R = Store
        .FinishPhoneChange("p", &Claim, &Phone, Next.as_ref())
        .await
        .unwrap();
    assert_eq!(R.Device, A);
    assert!(
        matches!(Store.BeginPhoneChange("p",&Claim).await.unwrap(),Stage::Done(Saved) if Saved==R)
    );
    assert!(
        Store
            .BeginPhoneChange(
                "p",
                &Change {
                    Request: "compete",
                    ..Claim
                }
            )
            .await
            .is_err()
    );
    let Switch = Change {
        Request: "switch",
        Target: Some((&Phone, 1)),
        Token: Some(&List[1].Token),
    };
    Store
        .PhoneEffect("p", &Phone, 1, "operation", "Pending")
        .await
        .unwrap();
    assert!(Store.BeginPhoneChange("p", &Switch).await.is_err());
    assert!(
        Store
            .PhoneEffect("p", &Phone, 1, "another", "Confirmed")
            .await
            .is_err()
    );
    Store
        .PhoneEffect("p", &Phone, 1, "operation", "Unknown")
        .await
        .unwrap();
    assert!(Store.BeginPhoneChange("p", &Switch).await.is_err());
    Store
        .PhoneEffect("p", &Phone, 1, "operation", "Confirmed")
        .await
        .unwrap();
    let Stage::Pending { Next, .. } = Store.BeginPhoneChange("p", &Switch).await.unwrap() else {
        panic!()
    };
    assert!(
        Store
            .OperatorPhone("p", &A, &Phone)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Store
            .BeginPhoneChange(
                "p",
                &Change {
                    Request: "other",
                    ..Switch
                }
            )
            .await
            .is_err()
    );
    drop(Links);
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Store.PhoneResources("p").await.unwrap()[0].Binding,
        "Frozen"
    );
    assert!(
        Store
            .FinishPhoneChange("p", &Switch, &Phone, Next.as_ref())
            .await
            .is_err()
    );
    let _Link = Store
        .ConnectMobile("p", &B, &B, Calls, Report.Phones.unwrap())
        .unwrap();
    let R = Store
        .FinishPhoneChange("p", &Switch, &Phone, Next.as_ref())
        .await
        .unwrap();
    assert_eq!((R.BindingRevision, R.Device), (2, B.clone()));
    assert!(
        Store
            .OperatorPhone("p", &A, &Phone)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Store
            .OperatorPhone("p", &B, &Phone)
            .await
            .unwrap()
            .is_some()
    );
    let Retire = Change {
        Request: "retire",
        Target: Some((&Phone, 2)),
        Token: None,
    };
    Store.BeginPhoneChange("p", &Retire).await.unwrap();
    Store
        .FinishPhoneChange("p", &Retire, &Phone, None)
        .await
        .unwrap();
    assert!(Store.Devices("p").await.unwrap().is_empty());
    assert!(Store.PhoneCandidates("p").await.unwrap().is_empty());
    assert_eq!(
        Store.PhoneResources("p").await.unwrap()[0].Binding,
        "Retired"
    );
    assert!(
        Store
            .OperatorPhone("p", &B, &Phone)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn DiscoveryOnlyListsAnOptedInOnlineNodeOfTheCaller() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let A = Join(&Store, "p", "A").await;
    let B = Join(&Store, "p", "B").await;
    let Registration = "87654321-4321-4765-8765-123456789012";
    let mut Report = PhoneCapabilities(Registration);
    let Phone = &mut Report.Phones.as_mut().unwrap()[0];
    Phone.Applications.clear();
    Phone.Trust = Some("a".repeat(64));
    Phone.State = PhoneState::Connected;
    Phone.ConnectionId = Some(ArmillaryServerPorts::Id());
    Store.SetOnline(&B, true);
    Store.RecordCapabilities(&B, &Report, None).await.unwrap();
    Report.PhoneDiscovery = Some(true);
    Store.RecordCapabilities(&A, &Report, None).await.unwrap();
    assert!(Store.DiscoveryNodes("p").await.unwrap().is_empty());
    Store.SetOnline(&A, true);
    assert!(Store.PhoneCandidates("p").await.unwrap().is_empty());
    assert!(Store.DiscoveryNodes("p").await.unwrap().is_empty());
    let (Calls, _Receiver) = tokio::sync::mpsc::channel(1);
    let Link = Store
        .ConnectMobile("p", &A, "A", Calls, Report.Phones.unwrap())
        .unwrap();
    let Nodes = Store.DiscoveryNodes("p").await.unwrap();
    assert_eq!(Nodes.len(), 1);
    assert_eq!(Nodes[0].Device, A);
    assert!(Store.DiscoveryNodes("foreign").await.unwrap().is_empty());
    let Matching = Store
        .MatchingCandidates("p", Some((&A, Registration)))
        .await
        .unwrap();
    assert_eq!(Matching.len(), 1);
    assert_eq!(Matching[0].Device, A);
    assert!(Matching[0].Applications.is_empty());
    drop(Link);
    assert!(Store.PhoneCandidates("p").await.unwrap().is_empty());
    assert!(Store.DiscoveryNodes("p").await.unwrap().is_empty());
}

#[tokio::test]
async fn ScreenConfigurationIsScopedVersionedAndBlockedDuringControl() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Db = Connect(Dir.path()).await;
    sqlx::query("INSERT INTO Phones(PrincipalId,PhoneId,Revision,State,Control) VALUES('owner','target',1,'Active','Ready')").execute(&Db).await.unwrap();
    let Draft: ScreenConfiguration = serde_json::from_value(serde_json::json!({
        "TargetId":"target","BindingRevision":1,"Revision":0,"Name":"Lab",
        "Source":{"Driver":"Picture","Endpoint":"a","Settings":{}},
        "Input":{"Driver":"Pointer","Endpoint":"b","Settings":{}},"Extras":[]
    }))
    .unwrap();
    assert!(Store.ConfigureScreen("other", Draft.clone()).await.is_err());
    let Saved = Store.ConfigureScreen("owner", Draft.clone()).await.unwrap();
    assert_eq!(Saved.Revision, 1);
    assert!(Store.ConfigureScreen("owner", Draft).await.is_err());
    assert!(
        Store
            .ScreenConfiguration("other", "target", 1)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Store
            .ScreenConfiguration("owner", "target", 2)
            .await
            .unwrap()
            .is_none()
    );
    let Loaded = Store
        .ScreenConfiguration("owner", "target", 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Loaded, Saved);
    sqlx::query("UPDATE Phones SET LeaseOwner='running'")
        .execute(&Db)
        .await
        .unwrap();
    assert!(
        Store
            .ConfigureScreen("owner", Loaded.clone())
            .await
            .is_err()
    );
    sqlx::query("UPDATE Phones SET LeaseOwner=NULL, Outcome='Unknown'")
        .execute(&Db)
        .await
        .unwrap();
    assert!(
        Store
            .ConfigureScreen("owner", Loaded.clone())
            .await
            .is_err()
    );
    sqlx::query("UPDATE Phones SET Outcome='Confirmed'")
        .execute(&Db)
        .await
        .unwrap();
    assert_eq!(
        Store
            .ConfigureScreen("owner", Loaded)
            .await
            .unwrap()
            .Revision,
        2
    );
}

#[tokio::test]
async fn ScreensAreScopedToBothDevicesAndClaimSourcesExclusively() {
    use ArmillaryProtocol::{ScreenAssignment, ScreenRead};
    let Directory = tempfile::tempdir().unwrap();
    let Store = Store::Open(Directory.path()).await.unwrap();
    let Node = Join(&Store, "owner", "Capture").await;
    let Receiver = Store.RegisterScreenDevice("owner", "Test").await.unwrap();
    let Other = Join(&Store, "other", "Hidden").await;
    let Registration = uuid::Uuid::new_v4().to_string();
    let mut Report = PhoneCapabilities(&Registration);
    Report.ScreenRegistration = Some(Registration.clone());
    Store
        .RecordCapabilities(&Node, &Report, None)
        .await
        .unwrap();
    assert_eq!(
        Store.ScreenRegistration("owner", &Node).await.unwrap(),
        Registration
    );
    assert!(Store.ScreenRegistration("other", &Node).await.is_err());
    let Choice:ScreenAssignment=serde_json::from_value(serde_json::json!({
        "DeviceId":Receiver.Id,"NodeId":Node,
        "Configuration":{"TargetId":"screen-new","BindingRevision":1,"Revision":0,"Name":"First",
        "Source":{"Driver":"Picture","Endpoint":"one","Settings":{}},"Input":{"Driver":"Pointer","Endpoint":"mouse","Settings":{}},"Extras":[]}
    })).unwrap();
    let Save = |Choice| Store.AssignScreen("owner", Choice, &Registration);
    let mut Foreign = Choice.clone();
    Foreign.DeviceId = Other;
    assert!(Save(Foreign).await.is_err());
    assert!(
        Store
            .AssignScreen("owner", Choice.clone(), "stale")
            .await
            .is_err()
    );
    let First = Save(Choice.clone()).await.unwrap();
    assert!(Save(Choice.clone()).await.is_err());
    let mut Second = Choice;
    Second.Configuration.Name = "Second".into();
    Second.Configuration.Source.Endpoint = "two".into();
    let Second = Save(Second).await.unwrap();
    assert_ne!(First.Configuration.TargetId, Second.Configuration.TargetId);
    assert_eq!(Store.ScreenTargets("owner").await.unwrap().Targets.len(), 2);
    assert!(
        Store
            .ScreenTargets("other")
            .await
            .unwrap()
            .Targets
            .is_empty()
    );
    let Read = ScreenRead {
        TargetId: First.Configuration.TargetId.clone(),
        Revision: 1,
        BindingRevision: 1,
    };
    assert_eq!(Store.ScreenAssignment("owner", &Read).await.unwrap(), First);
    let mut Moved = First.clone();
    Moved.DeviceId = Node.clone();
    assert_eq!(Save(Moved).await.unwrap().Configuration.Revision, 2);
    assert!(Store.ScreenAssignment("owner", &Read).await.is_err());
    assert!(Save(First).await.is_err());
    assert!(Store.RemoveScreen("owner", &Read).await.is_err());
    assert!(
        Store
            .ForgetScreenDevice("owner", &Receiver.Id)
            .await
            .is_err()
    );
    let Remove = ScreenRead {
        TargetId: Second.Configuration.TargetId,
        Revision: 1,
        BindingRevision: 1,
    };
    assert!(Store.RemoveScreen("other", &Remove).await.is_err());
    Store.RemoveScreen("owner", &Remove).await.unwrap();
    Store
        .ForgetScreenDevice("owner", &Receiver.Id)
        .await
        .unwrap();
    assert_eq!(Store.ScreenTargets("owner").await.unwrap().Targets.len(), 1);
}

#[tokio::test]
async fn OneInputBelongsToOneComputerAndItsPlacementsEndWithIt() {
    use ArmillaryProtocol::{ScreenAssignment, ScreenInput, ScreenInputRef, ScreenPlacementRecord};
    let Directory = tempfile::tempdir().unwrap();
    let Store = Store::Open(Directory.path()).await.unwrap();
    let Node = Join(&Store, "owner", "Capture").await;
    let Receiver = Store.RegisterScreenDevice("owner", "Test").await.unwrap();
    let Registration = uuid::Uuid::new_v4().to_string();
    let mut Report = PhoneCapabilities(&Registration);
    Report.ScreenRegistration = Some(Registration.clone());
    Store
        .RecordCapabilities(&Node, &Report, None)
        .await
        .unwrap();
    let Screen: ScreenAssignment = serde_json::from_value(serde_json::json!({
        "DeviceId":Receiver.Id,"NodeId":Node,
        "Configuration":{"TargetId":"screen-new","BindingRevision":1,"Revision":0,"Name":"First",
        "Source":{"Driver":"Picture","Endpoint":"one","Settings":{"VideoMode":"A"}},"Input":{"Driver":"ReadOnly","Endpoint":"none","Settings":{}},"Extras":[]}
    }))
    .unwrap();
    let Screen = Store
        .AssignScreen("owner", Screen, &Registration)
        .await
        .unwrap();
    let Input: ScreenInput = serde_json::from_value(serde_json::json!({
        "DeviceId":Receiver.Id,"NodeId":Node,"Revision":0,"Input":{"Driver":"Module","Endpoint":"one","Settings":{}}
    }))
    .unwrap();
    let Save = |Input| Store.AssignScreenInput("owner", Input, &Registration);
    assert!(
        Store
            .AssignScreenInput("owner", Input.clone(), "stale")
            .await
            .is_err()
    );
    let First = Save(Input.clone()).await.unwrap();
    assert_eq!(First.Revision, 1);
    // Neither a second input for this computer nor this module for another.
    assert_eq!(Save(Input.clone()).await.unwrap_err().Code, "Phone.Busy");
    let mut Elsewhere = Input.clone();
    Elsewhere.DeviceId = Node.clone();
    assert_eq!(Save(Elsewhere).await.unwrap_err().Code, "Phone.Busy");

    let Record = |Input: &ScreenInput, Screen: &ScreenAssignment| -> ScreenPlacementRecord {
        serde_json::from_value(serde_json::json!({
            "TargetId":Screen.Configuration.TargetId,"Revision":Screen.Configuration.Revision,
            "Placement":{"InputRevision":Input.Revision,"Area":{"Left":0,"Top":0,"Width":500000,"Height":1000000},"MaximumError":90,"ErrorLimit":600}
        }))
        .unwrap()
    };
    let Place = async |Store: &ArmillaryStore::Store| {
        Store
            .ScreenTargets("owner")
            .await
            .unwrap()
            .Targets
            .remove(0)
            .Placement
    };
    let Measured = Record(&First, &Screen);
    let Keep = [Measured.clone()];
    assert_eq!(
        Store.MeasurableScreens("owner", &First).await.unwrap(),
        std::slice::from_ref(&Screen.Configuration)
    );
    Store
        .RecordPlacements("owner", &First, &Keep)
        .await
        .unwrap();
    assert_eq!(Place(&Store).await, Some(Measured.Placement.clone()));
    // A new name leaves the screen where it is; another picture mode does not.
    let mut Renamed = Screen.clone();
    Renamed.Configuration.Name = "Other".into();
    let mut Renamed = Store
        .AssignScreen("owner", Renamed, &Registration)
        .await
        .unwrap();
    assert_eq!(Renamed.Placement, Some(Measured.Placement));
    assert_eq!(Place(&Store).await, Renamed.Placement);
    assert!(
        Store
            .RecordPlacements("owner", &First, &Keep)
            .await
            .is_err()
    );
    assert_eq!(Place(&Store).await, Renamed.Placement);
    Renamed
        .Configuration
        .Source
        .Settings
        .insert("VideoMode".into(), "B".into());
    let Changed = Store
        .AssignScreen("owner", Renamed, &Registration)
        .await
        .unwrap();
    assert!(Changed.Placement.is_none());
    assert!(Place(&Store).await.is_none());

    Store
        .RecordPlacements("owner", &First, &[Record(&First, &Changed)])
        .await
        .unwrap();
    // A place the system tells leaves the others as they are.
    Store.LocateScreens("owner", &First, &[]).await.unwrap();
    assert!(Place(&Store).await.is_some());
    // Other settings of the same module leave the screens where they are.
    let mut Tuned = First.clone();
    Tuned.Input.Settings.insert("Speed".into(), "Fast".into());
    let Second = Save(Tuned).await.unwrap();
    assert_eq!(Second.Revision, 2);
    let Kept = Record(&Second, &Changed).Placement;
    assert_eq!(Place(&Store).await, Some(Kept.clone()));
    assert!(Save(First.clone()).await.is_err());
    assert_eq!(Place(&Store).await, Some(Kept));
    let Name = |Revision| ScreenInputRef {
        DeviceId: Receiver.Id.clone(),
        Revision,
    };
    assert!(Store.ScreenInput("owner", &Name(1)).await.is_err());
    assert!(Store.ScreenInput("other", &Name(2)).await.is_err());
    Store
        .RecordPlacements("owner", &Second, &[Record(&Second, &Changed)])
        .await
        .unwrap();
    // Another module has to measure them again.
    let mut Swapped = Second;
    Swapped.Input.Endpoint = "another".into();
    Save(Swapped).await.unwrap();
    assert!(Place(&Store).await.is_none());
    assert!(Store.RemoveScreenInput("other", &Name(3)).await.is_err());
    Store.RemoveScreenInput("owner", &Name(3)).await.unwrap();
    assert!(Place(&Store).await.is_none());
    assert!(
        Store
            .ScreenTargets("owner")
            .await
            .unwrap()
            .Inputs
            .is_empty()
    );
}
