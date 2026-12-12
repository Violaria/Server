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
        .OpenFolder("folder.a", &A, "D:\\Workspace")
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
            &Joining("LILIES", None),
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
            &Joining("LILIES", Some(&Id)),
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
            &Joining("LILIES", Some(&Id)),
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
    let a = Join(&Store, "p", "LILIES").await;
    let a = a.as_str();
    Store
        .OpenFolder("folder.used", a, "D:\\Workspace")
        .await
        .unwrap();
    Store
        .OpenFolder("folder.spare", a, "D:\\Temp")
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
    let InUse = Store.DeleteFolder(a, "folder.used").await.unwrap_err();
    assert_eq!(InUse.Code, "Folder.InUse");
    // A closed Session still keeps the device of its folder.
    let Kept = Store.DeleteDevice(a).await.unwrap_err();
    assert_eq!(Kept.Code, "Folder.InUse");
    // A folder of another device is not this device's to forget.
    assert!(!Store.DeleteFolder("b", "folder.spare").await.unwrap());
    assert!(Store.DeleteFolder(a, "folder.spare").await.unwrap());
    assert_eq!(
        Counts(Store.Devices("p").await.unwrap()),
        [("D:\\Workspace".into(), 1)]
    );
    assert!(Store.Folder("folder.spare").await.unwrap().is_none());
    // Opened again, the folder is recorded again.
    Store
        .OpenFolder("folder.spare", a, "D:\\Temp")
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
            ('kkkkkkkkkkkk','p','Lilies','v','{\"Scopes\":[\"Sessions:Write\"],\"Grants\":{\"Models\":{\"Kind\":\"All\"},\"Recipes\":{\"Kind\":\"All\"},\"Workspaces\":{\"Kind\":\"All\"}}}');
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
        [Scope::SessionsWrite, Scope::DevicesJoin, Scope::DevicesShell]
    );
    Store.Close().await;
}
