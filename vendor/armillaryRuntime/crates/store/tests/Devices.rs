use ArmillaryProtocol::*;
use ArmillaryStore::Store;

async fn Connect(Dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(Dir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap()
}

fn Connecting(Id: &str, Name: &str) -> DeviceConnect {
    serde_json::from_value(serde_json::json!({"Id":Id,"Name":Name,"Platform":"Windows"})).unwrap()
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

#[tokio::test]
async fn TheFirstConnectionNamesADeviceAndLaterOnesKeepItsName() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert!(
        Store
            .ConnectDevice("p", &Connecting("a", "DESKTOP"))
            .await
            .unwrap()
    );
    assert!(
        Store
            .ConnectDevice("p", &Connecting("b", "DESKTOP"))
            .await
            .unwrap()
    );
    assert!(
        Store
            .ConnectDevice("p", &Connecting("c", "DESKTOP"))
            .await
            .unwrap()
    );
    // Another principal names its own devices.
    assert!(
        Store
            .ConnectDevice("q", &Connecting("d", "DESKTOP"))
            .await
            .unwrap()
    );
    // A device of another principal does not connect.
    assert!(
        !Store
            .ConnectDevice("q", &Connecting("a", "DESKTOP"))
            .await
            .unwrap()
    );
    assert_eq!(
        Names(&Store, "p").await,
        [("a", "DESKTOP"), ("b", "DESKTOP-2"), ("c", "DESKTOP-3")]
            .map(|(Id, Name)| (Id.into(), Name.into()))
    );
    assert_eq!(Names(&Store, "q").await, [("d".into(), "DESKTOP".into())]);

    Store.RenameDevice("a", "书房").await.unwrap();
    assert!(
        Store
            .ConnectDevice("p", &Connecting("a", "DESKTOP"))
            .await
            .unwrap()
    );
    assert_eq!(
        Names(&Store, "p").await[0],
        ("b".into(), "DESKTOP-2".into())
    );
    assert!(
        Names(&Store, "p")
            .await
            .contains(&("a".into(), "书房".into()))
    );

    // A name another device of the principal has is refused.
    let Taken = Store.RenameDevice("b", "书房").await.unwrap_err();
    assert_eq!(Taken.Code, "Device.NameTaken");
    assert!(
        Names(&Store, "p")
            .await
            .contains(&("b".into(), "DESKTOP-2".into()))
    );
    // Its own name and a name of another principal's device are free.
    Store.RenameDevice("a", "书房").await.unwrap();
    Store.RenameDevice("b", "DESKTOP").await.unwrap();
    // The freed name goes to the next device that connects first.
    assert!(
        Store
            .ConnectDevice("p", &Connecting("e", "DESKTOP-2"))
            .await
            .unwrap()
    );
    assert!(
        Names(&Store, "p")
            .await
            .contains(&("e".into(), "DESKTOP-2".into()))
    );
    Store.Close().await;
}

#[tokio::test]
async fn AFolderWithoutSessionsIsForgottenAndOneWithSessionsIsInUse() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store
        .ConnectDevice("p", &Connecting("a", "LILIES"))
        .await
        .unwrap();
    Store
        .OpenFolder("folder.used", "a", "D:\\Workspace")
        .await
        .unwrap();
    Store
        .OpenFolder("folder.spare", "a", "D:\\Temp")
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
    let InUse = Store.DeleteFolder("a", "folder.used").await.unwrap_err();
    assert_eq!(InUse.Code, "Folder.InUse");
    // A closed Session still keeps the device of its folder.
    let Kept = Store.DeleteDevice("a").await.unwrap_err();
    assert_eq!(Kept.Code, "Folder.InUse");
    // A folder of another device is not this device's to forget.
    assert!(!Store.DeleteFolder("b", "folder.spare").await.unwrap());
    assert!(Store.DeleteFolder("a", "folder.spare").await.unwrap());
    assert_eq!(
        Counts(Store.Devices("p").await.unwrap()),
        [("D:\\Workspace".into(), 1)]
    );
    assert!(Store.Folder("folder.spare").await.unwrap().is_none());
    // Opened again, the folder is recorded again.
    Store
        .OpenFolder("folder.spare", "a", "D:\\Temp")
        .await
        .unwrap();
    assert!(Store.Folder("folder.spare").await.unwrap().is_some());
    Pool.close().await;
    Store.Close().await;
}

#[tokio::test]
async fn SchemaStepNumbersDevicesThatShareANameAndKeepsNamesUnique() {
    let Dir = tempfile::tempdir().unwrap();
    Store::Open(Dir.path()).await.unwrap().Close().await;
    let Pool = Connect(Dir.path()).await;
    // Before step 41 a connection could give two devices one name; before
    // step 42 devices were called computers.
    sqlx::raw_sql(
        "DROP INDEX DevicesByName;
        ALTER TABLE Devices RENAME TO Computers;
        ALTER TABLE Folders RENAME COLUMN DeviceId TO ComputerId;
        INSERT INTO Computers(Id,PrincipalId,Name,Platform) VALUES
            ('a','p','DESKTOP','Linux'),('b','p','DESKTOP-2','Linux'),
            ('c','p','DESKTOP','Linux'),('d','q','DESKTOP','Linux');
        INSERT INTO Folders(Id,ComputerId,Path) VALUES ('folder.c','c','/work');
        PRAGMA user_version=40;",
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
        Store.RenameDevice("c", "DESKTOP").await.unwrap_err().Code,
        "Device.NameTaken"
    );
    let Kept = Store.Folder("folder.c").await.unwrap().unwrap();
    assert_eq!(
        (Kept.DeviceId.as_str(), Kept.Device.as_str()),
        ("c", "DESKTOP-3")
    );
    Store.Close().await;
}
