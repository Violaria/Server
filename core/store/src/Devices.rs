//! Devices and the folders that Sessions work in.
use super::*;
use ArmillaryProtocol::{
    DeviceCapabilities, DeviceFolder, DeviceIcon, DeviceJoin, DeviceMembership, DeviceProgramGrant,
    DeviceProgramView, DeviceView, Folder, FolderContext, FolderMode, PrincipalAccess,
};
use sqlx::SqliteConnection;
use std::collections::BTreeSet;

const Folder: &str = "SELECT f.Id,f.DeviceId,c.Name,c.Platform,f.Path,f.Name AS FolderName,f.HostMode,f.DeviceMode,f.Unmounted FROM Folders f JOIN Devices c ON c.Id=f.DeviceId";

/// `Name`, or the first of `Name-2`, `Name-3` and so on that `Taken` lacks.
fn FreeName(Name: &str, Taken: &BTreeSet<String>) -> String {
    (1..)
        .map(|Number| match Number {
            1 => Name.to_owned(),
            _ => format!("{Name}-{Number}"),
        })
        .find(|Candidate| !Taken.contains(Candidate))
        .unwrap_or_default()
}

/// Schema step 41: a later device of a principal with the name of an
/// earlier one is numbered, and names become unique per principal.
pub(crate) async fn UniqueNames(Connection: &mut SqliteConnection) -> sqlx::Result<()> {
    let Rows: Vec<(i64, String, String)> =
        sqlx::query_as("SELECT rowid,PrincipalId,Name FROM Computers ORDER BY rowid")
            .fetch_all(&mut *Connection)
            .await?;
    let mut Taken = BTreeMap::<String, BTreeSet<String>>::new();
    for (_, Principal, Name) in &Rows {
        Taken
            .entry(Principal.clone())
            .or_default()
            .insert(Name.clone());
    }
    let mut Kept = BTreeMap::<String, BTreeSet<String>>::new();
    for (Row, Principal, Name) in Rows {
        let Seen = Kept.entry(Principal.clone()).or_default();
        if Seen.insert(Name.clone()) {
            continue;
        }
        let Names = Taken.entry(Principal).or_default();
        let Free = FreeName(&Name, Names);
        Names.insert(Free.clone());
        Seen.insert(Free.clone());
        sqlx::query("UPDATE Computers SET Name=? WHERE rowid=?")
            .bind(Free)
            .bind(Row)
            .execute(&mut *Connection)
            .await?;
    }
    sqlx::raw_sql(
        "CREATE UNIQUE INDEX IF NOT EXISTS ComputersByName ON Computers(PrincipalId,Name)",
    )
    .execute(&mut *Connection)
    .await?;
    Ok(())
}

/// The column value of a mode.
fn ModeName(Mode: FolderMode) -> &'static str {
    match Mode {
        FolderMode::ReadWrite => "ReadWrite",
        FolderMode::ReadOnly => "ReadOnly",
    }
}
/// The mode in a `HostMode` or `DeviceMode` column.
fn ModeIn(Row: &SqliteRow, Column: &str) -> Result<FolderMode> {
    Decode(&Encode(&Row.get::<String, _>(Column))?)
}
/// The effective, Host and device modes of a folder row, each shown only
/// when read-only, as the protocol leaves read-write implicit.
fn Modes(Row: &SqliteRow) -> Result<(Option<FolderMode>, Option<FolderMode>, Option<FolderMode>)> {
    let Host = ModeIn(Row, "HostMode")?;
    let Device = ModeIn(Row, "DeviceMode")?;
    let Shown = |Mode: FolderMode| (Mode == FolderMode::ReadOnly).then_some(Mode);
    let Effective = if Host == FolderMode::ReadOnly || Device == FolderMode::ReadOnly {
        FolderMode::ReadOnly
    } else {
        FolderMode::ReadWrite
    };
    Ok((Shown(Effective), Shown(Host), Shown(Device)))
}

fn FolderRow(Row: &SqliteRow) -> Result<Folder> {
    let (Mode, HostMode, DeviceMode) = Modes(Row)?;
    Ok(Folder {
        Mode,
        HostMode,
        DeviceMode,
        Id: Row.get("Id"),
        DeviceId: Row.get("DeviceId"),
        Device: Row.get("Name"),
        Platform: Decode(&Encode(&Row.get::<String, _>("Platform"))?)?,
        Path: Row.get("Path"),
        Name: Row.get("FolderName"),
        Unmounted: (Row.get::<i64, _>("Unmounted") != 0).then_some(true),
    })
}

/// The standing of a device: whose it is, its credential and whether that is valid.
pub struct DeviceStanding {
    pub Owner: String,
    pub KeyId: Option<String>,
    pub Membership: DeviceMembership,
}

/// The device credential to record when a device joins.
pub struct DeviceCredential<'a> {
    pub KeyId: &'a str,
    pub Verifier: &'a str,
    pub Access: &'a PrincipalAccess,
}

pub(super) const Membership: &str = "CASE WHEN RevokedAt IS NOT NULL OR EXISTS(SELECT 1 FROM PrincipalKeys WHERE PrincipalKeys.KeyId=Devices.KeyId AND PrincipalKeys.RevokedAt IS NOT NULL) THEN 'Revoked' WHEN julianday(LeaseExpiresAt)<=julianday('now') THEN 'Expired' ELSE 'Active' END";

/// The remote commands that run on the device of the row.
const RunningJobs: &str = "(SELECT COUNT(*) FROM Jobs j WHERE j.Kind='RemoteCommand' AND j.State IN ('Queued','Running','Waiting') AND json_extract(j.Preview,'$.Job.Prepared.Device.Id')=Devices.Id)";

/// The end of a registration lease that starts now.
fn LeaseEnd(Days: u32) -> String {
    format!("strftime('%Y-%m-%dT%H:%M:%fZ','now','+{Days} days')")
}

/// Revokes the credential of a device.
pub(super) async fn RevokeCredential(
    Connection: &mut SqliteConnection,
    Device: &str,
) -> Result<()> {
    sqlx::query("UPDATE PrincipalKeys SET RevokedAt=COALESCE(RevokedAt,strftime('%Y-%m-%dT%H:%M:%fZ','now')) WHERE KeyId=(SELECT KeyId FROM Devices WHERE Id=?)")
        .bind(Device)
        .execute(&mut *Connection)
        .await
        .map_err(Database)?;
    Ok(())
}

impl Store {
    /// Joins a device to `principal`. `Rejoin` names a device of the
    /// principal that keeps its ID, number, name and folders; any other
    /// joins as a new device with a fresh ID and the next number, named after
    /// its host name. The earlier credential is revoked and `credential`, when
    /// given, recorded. Returns the device's ID.
    pub async fn JoinDevice(
        &self,
        Principal: &str,
        Join: &DeviceJoin,
        Credential: Option<DeviceCredential<'_>>,
        LeaseDays: u32,
    ) -> Result<String> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Id = Self::RegisterDevice(
            &mut Transaction,
            Principal,
            Join,
            Credential,
            LeaseDays,
            None,
        )
        .await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(Id)
    }

    pub(super) async fn RegisterDevice(
        Connection: &mut SqliteConnection,
        Principal: &str,
        Join: &DeviceJoin,
        Credential: Option<DeviceCredential<'_>>,
        LeaseDays: u32,
        Reserved: Option<&str>,
    ) -> Result<String> {
        let Kept: Option<(String, Option<String>, i64)> = match &Join.Rejoin {
            Some(Id) => {
                sqlx::query_as("SELECT Id,KeyId,Number FROM Devices WHERE Id=? AND PrincipalId=?")
                    .bind(Id)
                    .bind(Principal)
                    .fetch_optional(&mut *Connection)
                    .await
                    .map_err(Database)?
            }
            None => None,
        };
        let (Id, Number) = match Kept {
            Some((Id, Earlier, Number)) => {
                if let Some(Earlier) = Earlier {
                    sqlx::query("UPDATE PrincipalKeys SET RevokedAt=COALESCE(RevokedAt,strftime('%Y-%m-%dT%H:%M:%fZ','now')) WHERE KeyId=?")
                        .bind(Earlier)
                        .execute(&mut *Connection)
                        .await
                        .map_err(Database)?;
                }
                sqlx::query(&format!(
                    "UPDATE Devices SET KeyId=NULL,RevokedAt=NULL,Platform=?,SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now'),LeaseExpiresAt={} WHERE Id=?",
                    LeaseEnd(LeaseDays)
                ))
                .bind(Wire(&Join.Platform)?)
                .bind(&Id)
                .execute(&mut *Connection)
                .await
                .map_err(Database)?;
                (Id, Number)
            }
            None => {
                let Taken: BTreeSet<String> =
                    sqlx::query_scalar("SELECT Name FROM Devices WHERE PrincipalId=?")
                        .bind(Principal)
                        .fetch_all(&mut *Connection)
                        .await
                        .map_err(Database)?
                        .into_iter()
                        .collect();
                let Number: i64 = sqlx::query_scalar(
                    "INSERT INTO DeviceNumbers(PrincipalId,Last) VALUES(?,1) ON CONFLICT(PrincipalId) DO UPDATE SET Last=Last+1 RETURNING Last",
                )
                .bind(Principal)
                .fetch_one(&mut *Connection)
                .await
                .map_err(Database)?;
                let Id = match Reserved {
                    Some(Id) => Id.to_string(),
                    None => uuid::Uuid::new_v4().to_string(),
                };
                // The guest of a sandbox goes by the sandbox's name.
                let Sandbox: Option<String> =
                    sqlx::query_scalar("SELECT Id FROM Sandboxes WHERE DeviceId=?")
                        .bind(&Id)
                        .fetch_optional(&mut *Connection)
                        .await
                        .map_err(Database)?;
                // The guest of a sandbox goes by the sandbox's name.
                let Name = match Sandbox.as_deref() {
                    Some(Sandbox) => Sandbox,
                    None => Join.Name.trim(),
                };
                sqlx::query(&format!(
                    "INSERT INTO Devices(Id,PrincipalId,Name,Platform,Number,LeaseExpiresAt) VALUES(?,?,?,?,?,{})",
                    LeaseEnd(LeaseDays)
                ))
                .bind(&Id)
                .bind(Principal)
                .bind(FreeName(Name, &Taken))
                .bind(Wire(&Join.Platform)?)
                .bind(Number)
                .execute(&mut *Connection)
                .await
                .map_err(Database)?;
                (Id, Number)
            }
        };
        if let Some(Credential) = Credential {
            sqlx::query("INSERT INTO PrincipalKeys(KeyId,PrincipalId,Name,Verifier,Access,CreatedBy,DeviceId) VALUES(?,?,?,?,?,?,?)")
                .bind(Credential.KeyId)
                .bind(Principal)
                .bind(format!("#{Number}"))
                .bind(Credential.Verifier)
                .bind(Encode(Credential.Access)?)
                .bind(Principal)
                .bind(&Id)
                .execute(&mut *Connection)
                .await
                .map_err(Database)?;
            sqlx::query("UPDATE Devices SET KeyId=? WHERE Id=?")
                .bind(Credential.KeyId)
                .bind(&Id)
                .execute(&mut *Connection)
                .await
                .map_err(Database)?;
        }
        if let Some(Capabilities) = &Join.Capabilities {
            Self::WriteCapabilities(Connection, &Id, Capabilities, None).await?;
        }
        Ok(Id)
    }
    /// Records what a device reported about itself. An allowed program
    /// whose reported digest differs, or that the device no longer reports,
    /// is no longer allowed.
    pub async fn RecordCapabilities(
        &self,
        Id: &str,
        Capabilities: &DeviceCapabilities,
        Digest: Option<&str>,
    ) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Self::WriteCapabilities(&mut Transaction, Id, Capabilities, Digest).await?;
        Transaction.commit().await.map_err(Database)
    }

    async fn WriteCapabilities(
        Connection: &mut SqliteConnection,
        Id: &str,
        Capabilities: &DeviceCapabilities,
        Digest: Option<&str>,
    ) -> Result<()> {
        // A v3 peer may still send mobile data. It is never device inventory.
        let Sanitized;
        let Capabilities = if Capabilities.Phones.is_some() || Capabilities.PhoneDiscovery.is_some()
        {
            Sanitized = DeviceCapabilities {
                Phones: None,
                PhoneDiscovery: None,
                ..Capabilities.clone()
            };
            &Sanitized
        } else {
            Capabilities
        };
        let Allowed: Option<String> =
            sqlx::query_scalar("SELECT AllowedPrograms FROM Devices WHERE Id=?")
                .bind(Id)
                .fetch_optional(&mut *Connection)
                .await
                .map_err(Database)?;
        let Allowed: Vec<DeviceProgramGrant> = Decode(&Allowed.unwrap_or_else(|| "[]".into()))?;
        let Kept: Vec<&DeviceProgramGrant> = Allowed
            .iter()
            .filter(|Grant| {
                Capabilities
                    .Programs
                    .iter()
                    .any(|Program| Program.Name == Grant.Name && Program.Sha256 == Grant.Sha256)
            })
            .collect();
        sqlx::query("UPDATE Devices SET Capabilities=?,CapabilitiesDigest=?,CapabilitiesAt=strftime('%Y-%m-%dT%H:%M:%fZ','now'),AllowedPrograms=? WHERE Id=?")
            .bind(Encode(Capabilities)?)
            .bind(Digest)
            .bind(Encode(&Kept)?)
            .bind(Id)
            .execute(&mut *Connection)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// The programs of a device Sessions may run, each with its digest.
    pub async fn SetDevicePrograms(&self, Id: &str, Allowed: &[DeviceProgramGrant]) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Devices SET AllowedPrograms=? WHERE Id=?")
            .bind(Encode(&Allowed)?)
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// Renews the registration lease of a device and records its platform.
    pub async fn RenewDeviceLease(
        &self,
        Id: &str,
        Platform: &ArmillaryProtocol::DevicePlatform,
        LeaseDays: u32,
    ) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query(&format!(
            "UPDATE Devices SET Platform=?,SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now'),LeaseExpiresAt={} WHERE Id=?",
            LeaseEnd(LeaseDays)
        ))
        .bind(Wire(Platform)?)
        .bind(Id)
        .execute(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(())
    }
    /// Revokes the credential of a device and keeps the device.
    pub async fn RevokeDevice(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        RevokeCredential(&mut Transaction, Id).await?;
        sqlx::query("UPDATE Devices SET RevokedAt=COALESCE(RevokedAt,strftime('%Y-%m-%dT%H:%M:%fZ','now')) WHERE Id=?")
            .bind(Id)
            .execute(&mut *Transaction)
            .await
            .map_err(Database)?;
        Transaction.commit().await.map_err(Database)
    }
    /// Whose a device is, its credential and whether that is valid.
    pub async fn DeviceStanding(&self, Id: &str) -> Result<Option<DeviceStanding>> {
        let Row: Option<(String, Option<String>, String)> = sqlx::query_as(&format!(
            "SELECT PrincipalId,KeyId,{Membership} FROM Devices WHERE Id=?"
        ))
        .bind(Id)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?;
        Row.map(|(Owner, KeyId, State)| {
            Ok(DeviceStanding {
                Owner,
                KeyId,
                Membership: Decode(&Encode(&State)?)?,
            })
        })
        .transpose()
    }
    /// Gives a device another name, unique among those of its principal,
    /// another icon, or both, in one transaction.
    pub async fn UpdateDevice(
        &self,
        Id: &str,
        Name: Option<&str>,
        Icon: Option<&DeviceIcon>,
    ) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        if let Some(Name) = Name {
            let Taken: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM Devices c JOIN Devices o ON o.PrincipalId=c.PrincipalId WHERE c.Id=? AND o.Id<>c.Id AND o.Name=?)",
            )
            .bind(Id)
            .bind(Name)
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Database)?;
            if Taken {
                return Err(
                    Fault::New("Device.NameTaken", "Another device has this name")
                        .Param("Name", Name),
                );
            }
            sqlx::query("UPDATE Devices SET Name=? WHERE Id=?")
                .bind(Name)
                .bind(Id)
                .execute(&mut *Transaction)
                .await
                .map_err(Database)?;
        }
        if let Some(Icon) = Icon {
            sqlx::query("UPDATE Devices SET Icon=? WHERE Id=?")
                .bind(Encode(Icon)?.trim_matches('"'))
                .bind(Id)
                .execute(&mut *Transaction)
                .await
                .map_err(Database)?;
        }
        Transaction.commit().await.map_err(Database)?;
        Ok(())
    }
    /// Names a folder of a device, or clears its name; the folder, or none
    /// when the device has no such folder.
    pub async fn NameFolder(
        &self,
        Device: &str,
        Id: &str,
        Name: Option<&str>,
    ) -> Result<Option<Folder>> {
        let _Lock = self.Write.Lock().await;
        let Done = sqlx::query("UPDATE Folders SET Name=? WHERE Id=? AND DeviceId=?")
            .bind(Name)
            .bind(Id)
            .bind(Device)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        if Done.rows_affected() != 1 {
            return Ok(None);
        }
        self.Folder(Id).await
    }
    /// Sets the Host's mode of a folder of a device; the folder, or none when
    /// the device has no such folder.
    pub async fn SetFolderMode(
        &self,
        Device: &str,
        Id: &str,
        Mode: FolderMode,
    ) -> Result<Option<Folder>> {
        let _Lock = self.Write.Lock().await;
        let Done = sqlx::query("UPDATE Folders SET HostMode=? WHERE Id=? AND DeviceId=?")
            .bind(ModeName(Mode))
            .bind(Id)
            .bind(Device)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        if Done.rows_affected() != 1 {
            return Ok(None);
        }
        self.Folder(Id).await
    }
    /// Unmounts a folder of a device: kept, with its Sessions, when Sessions
    /// work there and forgotten otherwise. Refused while a run is active there.
    pub async fn UnmountFolder(&self, Device: &str, Id: &str) -> Result<bool> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Busy: i64 = sqlx::query_scalar(
            "SELECT COUNT(DISTINCT r.SessionId) FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE s.WorkspaceId=? AND r.State IN ('Queued','Running','AwaitingPermission','ReconcileRequired')",
        )
        .bind(Id)
        .fetch_one(&mut *Transaction)
        .await
        .map_err(Database)?;
        if Busy > 0 {
            return Err(
                Fault::New("Folder.Busy", "Sessions in this folder are running")
                    .Param("Sessions", Busy),
            );
        }
        let Sessions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM Sessions WHERE WorkspaceId=?")
            .bind(Id)
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Database)?;
        let Done = if Sessions > 0 {
            sqlx::query("UPDATE Folders SET Unmounted=1 WHERE Id=? AND DeviceId=?")
        } else {
            sqlx::query("DELETE FROM Folders WHERE Id=? AND DeviceId=?")
        }
        .bind(Id)
        .bind(Device)
        .execute(&mut *Transaction)
        .await
        .map_err(Database)?;
        Transaction.commit().await.map_err(Database)?;
        Ok(Done.rows_affected() == 1)
    }
    /// Mounts an unmounted folder of a device again; its Sessions return.
    pub async fn MountFolder(&self, Device: &str, Id: &str) -> Result<Option<Folder>> {
        {
            let _Lock = self.Write.Lock().await;
            let Done = sqlx::query("UPDATE Folders SET Unmounted=0 WHERE Id=? AND DeviceId=?")
                .bind(Id)
                .bind(Device)
                .execute(&self.Pool)
                .await
                .map_err(Database)?;
            if Done.rows_affected() == 0 {
                return Ok(None);
            }
        }
        self.Folder(Id).await
    }
    /// The folders unmounted on the Host.
    pub async fn UnmountedFolders(&self) -> Result<std::collections::BTreeSet<String>> {
        sqlx::query_scalar("SELECT Id FROM Folders WHERE Unmounted=1")
            .fetch_all(&self.Pool)
            .await
            .map(|Rows: Vec<String>| Rows.into_iter().collect())
            .map_err(Database)
    }
    pub async fn SeeDevice(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Devices SET SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// The principal a device belongs to.
    pub async fn DeviceOwner(&self, Id: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT PrincipalId FROM Devices WHERE Id=?")
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)
    }
    pub async fn Devices(&self, Principal: &str) -> Result<Vec<DeviceView>> {
        let mut Views = Vec::new();
        for Row in sqlx::query(
            &format!("SELECT Id,Number,Name,Icon,Platform,SeenAt,LeaseExpiresAt,Capabilities,CapabilitiesAt,AllowedPrograms,{Membership} AS Membership,{RunningJobs} AS Jobs FROM Devices WHERE PrincipalId=? ORDER BY Number"),
        )
        .bind(Principal)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        {
            let Id: String = Row.get("Id");
            let Folders = sqlx::query("SELECT f.Id,f.DeviceId,c.Name,c.Platform,f.Path,f.Name AS FolderName,f.HostMode,f.DeviceMode,f.Unmounted,(SELECT COUNT(*) FROM Sessions s WHERE s.WorkspaceId=f.Id) AS Sessions FROM Folders f JOIN Devices c ON c.Id=f.DeviceId WHERE f.DeviceId=? ORDER BY f.Path")
                .bind(&Id)
                .fetch_all(&self.Pool)
                .await
                .map_err(Database)?;
            let mut Capabilities: Option<DeviceCapabilities> = Row
                .get::<Option<String>, _>("Capabilities")
                .map(|Text| Decode(&Text))
                .transpose()?;
            let Allowed: Vec<DeviceProgramGrant> = Decode(&Row.get::<String, _>("AllowedPrograms"))?;
            let Programs = Capabilities
                .iter()
                .flat_map(|Capabilities| &Capabilities.Programs)
                .map(|Program| DeviceProgramView {
                    Allowed: Allowed
                        .iter()
                        .any(|Grant| Grant.Name == Program.Name && Grant.Sha256 == Program.Sha256),
                    Name: Program.Name.clone(),
                    Path: Program.Path.clone(),
                    Sha256: Program.Sha256.clone(),
                    Interpreter: Program.Interpreter,
                })
                .collect();
            if let Some(C) = &mut Capabilities { C.Phones = None; C.PhoneDiscovery = None; }
            let Phones = None;
            Views.push(DeviceView {
                Phones,
                Capabilities,
                CapabilitiesAt: Row.get("CapabilitiesAt"),
                Programs,
                Jobs: Row.get::<i64, _>("Jobs") as u64,
                Number: Row.get::<i64, _>("Number") as u64,
                Membership: Decode(&Encode(&Row.get::<String, _>("Membership"))?)?,
                LeaseExpiresAt: Row.get("LeaseExpiresAt"),
                Name: Row.get("Name"),
                Icon: Row
                    .get::<Option<String>, _>("Icon")
                    .map(|Icon| Decode(&Encode(&Icon)?))
                    .transpose()?,
                Platform: Decode(&Encode(&Row.get::<String, _>("Platform"))?)?,
                Online: self.Online(&Id),
                SeenAt: Row.get("SeenAt"),
                Folders: Folders
                    .iter()
                    .map(|Row| {
                        let Opened = FolderRow(Row)?;
                        Ok(DeviceFolder {
                            Id: Opened.Id,
                            DeviceId: Opened.DeviceId,
                            Device: Opened.Device,
                            Platform: Opened.Platform,
                            Path: Opened.Path,
                            Name: Opened.Name,
                            Mode: Opened.Mode,
                            HostMode: Opened.HostMode,
                            DeviceMode: Opened.DeviceMode,
                            Unmounted: Opened.Unmounted,
                            Sessions: Row.get::<i64, _>("Sessions") as u64,
                        })
                    })
                    .collect::<Result<_>>()?,
                Id,
            });
        }
        Ok(Views)
    }
    /// The folder of a device at `path`, recorded under `id` the first time,
    /// with the mode the device mounts it in.
    pub async fn OpenFolder(
        &self,
        Id: &str,
        Device: &str,
        Path: &str,
        Mode: FolderMode,
    ) -> Result<Folder> {
        {
            let _Lock = self.Write.Lock().await;
            sqlx::query(
                "INSERT INTO Folders(Id,DeviceId,Path,DeviceMode) VALUES(?,?,?,?) ON CONFLICT(Id) DO UPDATE SET DeviceMode=excluded.DeviceMode,Unmounted=0",
            )
            .bind(Id)
            .bind(Device)
            .bind(Path)
            .bind(ModeName(Mode))
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        }
        self.Folder(Id)
            .await?
            .ok_or_else(|| Fault::New("Storage.Failure", "Folder was not recorded"))
    }
    pub async fn Folder(&self, Id: &str) -> Result<Option<Folder>> {
        sqlx::query(&format!("{Folder} WHERE f.Id=?"))
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .as_ref()
            .map(FolderRow)
            .transpose()
    }
    /// The instructions and skills of a folder, as its device reported them last.
    pub async fn FolderContext(&self, Id: &str) -> Result<Option<FolderContext>> {
        let Text: Option<Option<String>> =
            sqlx::query_scalar("SELECT Context FROM Folders WHERE Id=?")
                .bind(Id)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        Text.flatten().map(|Text| Decode(&Text)).transpose()
    }
    pub async fn SetFolderContext(&self, Id: &str, Context: &FolderContext) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Folders SET Context=? WHERE Id=?")
            .bind(Encode(Context)?)
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// The principal of each folder.
    pub async fn FolderOwners(&self) -> Result<BTreeMap<String, String>> {
        sqlx::query_as("SELECT f.Id,c.PrincipalId FROM Folders f JOIN Devices c ON c.Id=f.DeviceId")
            .fetch_all(&self.Pool)
            .await
            .map(|Rows: Vec<(String, String)>| Rows.into_iter().collect())
            .map_err(Database)
    }
    pub async fn DeleteDevice(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Sessions: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM Sessions s JOIN Folders f ON f.Id=s.WorkspaceId WHERE f.DeviceId=?",
        )
        .bind(Id)
        .fetch_one(&mut *Transaction)
        .await
        .map_err(Database)?;
        if Sessions > 0 {
            return Err(Fault::New(
                "Folder.InUse",
                "Sessions still work in a folder of this device",
            )
            .Param("Sessions", Sessions));
        }
        RevokeCredential(&mut Transaction, Id).await?;
        for Statement in [
            "DELETE FROM Folders WHERE DeviceId=?",
            "DELETE FROM Devices WHERE Id=?",
        ] {
            sqlx::query(Statement)
                .bind(Id)
                .execute(&mut *Transaction)
                .await
                .map_err(Database)?;
        }
        Transaction.commit().await.map_err(Database)
    }
    /// Whether a device is connected to this Host.
    pub fn Online(&self, Device: &str) -> bool {
        self.Connected
            .read()
            .is_ok_and(|Connected| Connected.contains(Device))
    }
    pub fn SetOnline(&self, Device: &str, Online: bool) {
        if let Ok(mut Connected) = self.Connected.write() {
            if Online {
                Connected.insert(Device.into());
            } else {
                Connected.remove(Device);
            }
        }
    }
}
