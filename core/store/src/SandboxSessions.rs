//! A session and its claim are committed together. A released lease never makes
//! an old session ordinary, even if the guest was reset or disappeared.
use super::*;
use ArmillaryServerPorts::Principals::{Caller, Intersect, LocalOwner, Resource};

#[derive(Clone)]
pub struct SandboxBinding {
    pub Selection: SandboxSelection,
    pub Identity: SandboxIdentity,
    pub PrincipalId: String,
    pub IssuerKeyId: Option<String>,
    pub HostId: String,
    pub PairingId: String,
}

impl SandboxBinding {
    pub fn SameSelection(&self, Other: &SandboxSelection) -> bool {
        self.Selection.Id == Other.Id
            && self.Selection.Generation == Other.Generation
            && self.Selection.Mode == Other.Mode
            && self.Selection.ExpiresAtUnixSeconds == Other.ExpiresAtUnixSeconds
    }
}

fn Denied() -> Fault {
    Fault::New(
        "Sandbox.NotGranted",
        "The session no longer has its original sandbox authority",
    )
}

fn Busy() -> Fault {
    Fault::New(
        "Sandbox.Busy",
        "The sandbox cannot be assigned to this session",
    )
}

fn Lease(Row: SqliteRow) -> SandboxLease {
    SandboxLease {
        Id: Row.get("Id"),
        SandboxId: Row.get("SandboxId"),
        Generation: Row.get::<i64, _>("Generation") as u64,
        PrincipalId: Row.get("PrincipalId"),
        SessionId: Row.get("SessionId"),
        DeviceId: Row.get("DeviceId"),
        FolderId: Row.get("FolderId"),
        ExpiresAtUnixSeconds: Row.get::<i64, _>("ExpiresAtUnixSeconds") as u64,
    }
}

impl Store {
    async fn OpenSandboxLease(
        &self,
        Session: Option<&str>,
        Instance: Option<&str>,
    ) -> Result<Option<SandboxLease>> {
        Ok(sqlx::query(
            "SELECT * FROM SandboxLeases WHERE ReleasedAt IS NULL AND (SessionId=? OR SandboxId=?)",
        )
        .bind(Session)
        .bind(Instance)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .map(Lease))
    }
    pub async fn SessionSandboxLease(&self, Session: &str) -> Result<Option<SandboxLease>> {
        self.OpenSandboxLease(Some(Session), None).await
    }
    pub async fn SandboxLeaseForInstance(&self, Sandbox: &str) -> Result<Option<SandboxLease>> {
        self.OpenSandboxLease(None, Some(Sandbox)).await
    }
    pub async fn SandboxLeaseDue(&self, Id: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM SandboxLeases L JOIN Sessions S ON S.Id=L.SessionId
          WHERE L.Id=? AND L.ReleasedAt IS NULL AND (L.ExpiresAtUnixSeconds<=unixepoch() OR S.State IN ('Closing','Closed')))")
          .bind(Id).fetch_one(&self.Pool).await.map_err(Database)
    }
    pub async fn ReleaseStoppedSandboxLease(&self, Id: &str) -> Result<()> {
        let _Guard = self.Write.Lock().await;
        let Changed = sqlx::query(
            "UPDATE SandboxLeases AS L SET ReleasedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now')
          WHERE L.Id=? AND L.ReleasedAt IS NULL AND (L.ExpiresAtUnixSeconds<=unixepoch() OR
          EXISTS(SELECT 1 FROM Sessions S WHERE S.Id=L.SessionId AND S.State='Closed'))
          AND EXISTS(SELECT 1 FROM Sandboxes V WHERE V.Id=L.SandboxId AND V.State='Stopped'
            AND V.Generation=L.Generation AND V.DeviceId=L.DeviceId AND V.FolderId=L.FolderId)
          AND NOT EXISTS(SELECT 1 FROM SandboxOperations O WHERE O.SandboxId=L.SandboxId
            AND O.State IN ('Pending','Approved','Dispatched','Unknown'))",
        )
        .bind(Id)
        .execute(&self.Pool)
        .await
        .map_err(Database)?;
        if Changed.rows_affected() == 1
            || sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM SandboxLeases WHERE Id=? AND ReleasedAt IS NOT NULL)",
            )
            .bind(Id)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)?
        {
            Ok(())
        } else {
            Err(Busy())
        }
    }

    pub async fn SandboxBound(&self, Session: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM SandboxSessions WHERE SessionId=?)")
            .bind(Session)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)
    }

    pub async fn SandboxFolders(&self) -> Result<std::collections::BTreeSet<String>> {
        let Items: Vec<String> = sqlx::query_scalar(
            "SELECT FolderId FROM Sandboxes WHERE FolderId IS NOT NULL UNION SELECT FolderId FROM SandboxSessions
             UNION SELECT Id FROM Folders WHERE DeviceId IN (SELECT DeviceId FROM Sandboxes UNION SELECT DeviceId FROM SandboxSessions)"
        ).fetch_all(&self.Pool).await.map_err(Database)?;
        Ok(Items.into_iter().collect())
    }

    pub async fn SandboxDevice(&self, Device: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sandboxes WHERE DeviceId=?1) OR EXISTS(SELECT 1 FROM SandboxSessions WHERE DeviceId=?1)")
            .bind(Device).fetch_one(&self.Pool).await.map_err(Database)
    }

    pub async fn SandboxSession(&self, Session: &str) -> Result<Option<SandboxBinding>> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        Current(&mut Tx, Session).await
    }
}

pub(super) async fn ForDispatch(
    Tx: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<Option<SandboxBinding>> {
    let Binding = Current(Tx, Session).await?;
    if Binding.is_some()
        && !sqlx::query_scalar::<_, bool>("SELECT State='Active' FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_one(&mut **Tx)
            .await
            .map_err(Database)?
    {
        return Err(Denied());
    }
    Ok(Binding)
}

pub(super) async fn Current(
    Tx: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<Option<SandboxBinding>> {
    let Row=sqlx::query("SELECT B.*,C.SessionId AS Valid,L.ExpiresAtUnixSeconds,json_extract(S.Snapshot,'$.Recipe.Id') AS Recipe
      FROM SandboxSessions B JOIN Sessions S ON S.Id=B.SessionId
      LEFT JOIN CurrentSandboxSessions C ON C.SessionId=B.SessionId
      LEFT JOIN SandboxLeases L ON B.LeaseId=L.Id WHERE B.SessionId=?")
      .bind(Session).fetch_optional(&mut **Tx).await.map_err(Database)?;
    let Some(Row) = Row else { return Ok(None) };
    if Row.get::<Option<&str>, _>("Valid").is_none() {
        return Err(Denied());
    }
    let PrincipalId: String = Row.get("PrincipalId");
    let IssuerKeyId: Option<String> = Row.get("IssuerKeyId");
    if let Some(Key) = &IssuerKeyId {
        let (Principal,Credential):(String,String)=sqlx::query_as("SELECT P.Access,K.Access FROM Principals P JOIN PrincipalKeys K ON K.PrincipalId=P.Id WHERE P.Id=? AND K.KeyId=? AND K.DeviceId IS NULL AND P.Status='Active' AND K.RevokedAt IS NULL AND (K.ExpiresAt IS NULL OR julianday(K.ExpiresAt)>julianday('now'))")
            .bind(&PrincipalId).bind(Key).fetch_optional(&mut **Tx).await.map_err(Database)?.ok_or_else(Denied)?;
        let Issuer = Caller::Principal {
            Id: PrincipalId.clone(),
            KeyId: IssuerKeyId.clone(),
            Access: Box::new(Intersect(&Decode(&Principal)?, &Decode(&Credential)?)),
        };
        if !Issuer.HasScope(&Scope::SandboxesUse)
            || !Issuer.HasScope(&Scope::SessionsWrite)
            || !Issuer.Allows(Resource::Workspaces, Row.get("FolderId"))
            || !Issuer.Allows(Resource::Recipes, Row.get("Recipe"))
        {
            return Err(Denied());
        }
    } else if PrincipalId != LocalOwner {
        return Err(Denied());
    }
    Ok(Some(SandboxBinding {
        Selection: SandboxSelection {
            Id: Row.get("SandboxId"),
            Generation: Row.get::<i64, _>("Generation") as u64,
            Mode: Decode(&Encode(&Row.get::<&str, _>("Mode"))?)?,
            ExpiresAtUnixSeconds: Row
                .get::<Option<i64>, _>("ExpiresAtUnixSeconds")
                .map(|Value| Value as u64),
            WaitMilliseconds: 0,
        },
        Identity: Decode(Row.get("Identity"))?,
        PrincipalId,
        IssuerKeyId,
        HostId: Row.get("HostId"),
        PairingId: Row.get("PairingId"),
    }))
}

pub(super) async fn Admit(
    Tx: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Workspace: &str,
    Binding: Option<&SandboxBinding>,
) -> Result<()> {
    let Some(Binding) = Binding else {
        let Managed:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sandboxes WHERE FolderId=?1 OR DeviceId=(SELECT DeviceId FROM Folders WHERE Id=?1)) OR EXISTS(SELECT 1 FROM SandboxSessions WHERE FolderId=?1)")
          .bind(Workspace).fetch_one(&mut **Tx).await.map_err(Database)?;
        return if Managed { Err(Denied()) } else { Ok(()) };
    };
    let Guest = &Binding.Identity;
    let Choice = &Binding.Selection;
    if Workspace != Guest.FolderId
        || Choice.Generation != Guest.Generation
        || Guest.PrincipalId == Binding.PrincipalId
    {
        return Err(Denied());
    }
    let Result=sqlx::query("UPDATE Sandboxes SET State='Ready' WHERE Id=? AND Generation=? AND Mode=? AND DeviceId=? AND FolderId=? AND State IN ('Starting','Ready')
        AND NOT EXISTS(SELECT 1 FROM SandboxOperations WHERE SandboxId=Sandboxes.Id AND State IN ('Pending','Approved','Dispatched','Unknown'))")
        .bind(&Choice.Id).bind(Choice.Generation as i64).bind(Wire(&Choice.Mode)?).bind(&Guest.DeviceId).bind(Workspace)
        .execute(&mut **Tx).await.map_err(Database)?;
    if Result.rows_affected() != 1 {
        return Err(Busy());
    }
    let LeaseId = match (&Choice.Mode, Choice.ExpiresAtUnixSeconds) {
        (SandboxMode::Resident, None) => None,
        (SandboxMode::Exclusive, Some(Until)) => {
            let Key = Id();
            let Claim=sqlx::query("INSERT INTO SandboxLeases(Id,SandboxId,Generation,PrincipalId,SessionId,DeviceId,FolderId,ExpiresAtUnixSeconds)
                SELECT ?1,?2,?3,?4,?5,?6,?7,?8 WHERE ?8>unixepoch() AND ?8<=unixepoch()+?9
                AND NOT EXISTS(SELECT 1 FROM SandboxSessions WHERE SandboxId=?2 AND Generation=?3)
                ON CONFLICT DO NOTHING")
                .bind(&Key).bind(&Choice.Id).bind(Choice.Generation as i64).bind(&Binding.PrincipalId).bind(Session)
                .bind(&Guest.DeviceId).bind(Workspace).bind(Until as i64).bind(LimitSandboxLeaseSeconds as i64)
                .execute(&mut **Tx).await.map_err(Database)?;
            if Claim.rows_affected() != 1 {
                return Err(Busy());
            }
            Some(Key)
        }
        _ => return Err(Denied()),
    };
    sqlx::query("INSERT INTO SandboxSessions(SessionId,SandboxId,Generation,PrincipalId,IssuerKeyId,DeviceId,FolderId,Identity,PairingId,HostId,Mode,LeaseId)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?)").bind(Session).bind(&Choice.Id).bind(Choice.Generation as i64)
        .bind(&Binding.PrincipalId).bind(&Binding.IssuerKeyId).bind(&Guest.DeviceId).bind(Workspace).bind(Encode(Guest)?)
        .bind(&Binding.PairingId).bind(&Binding.HostId).bind(Wire(&Choice.Mode)?).bind(LeaseId)
        .execute(&mut **Tx).await.map_err(Database)?;
    Current(Tx, Session).await?.ok_or_else(Denied)?;
    Ok(())
}

impl Store {
    /// Select before matching names, capabilities or wildcards. A guest
    /// belongs to a distinct device principal, never to the session operator.
    pub async fn SessionDevices(&self, Session: &str) -> Result<Vec<DeviceView>> {
        if let Some(Binding) = self.SandboxSession(Session).await? {
            let Guest = Binding.Identity;
            let mut Items = self.Devices(&Guest.PrincipalId).await?;
            Items.retain(|D| D.Id == Guest.DeviceId);
            return Ok(Items);
        }
        let Principal = self
            .SessionPrincipal(Session)
            .await?
            .unwrap_or_else(|| LocalOwner.into());
        let mut Items = self.Devices(&Principal).await?;
        let Reserved:Vec<String>=sqlx::query_scalar("SELECT DeviceId FROM Sandboxes WHERE DeviceId IS NOT NULL UNION SELECT DeviceId FROM SandboxSessions")
            .fetch_all(&self.Pool).await.map_err(Database)?;
        Items.retain(|D| !Reserved.contains(&D.Id));
        Ok(Items)
    }

    pub async fn RequireOrdinaryTransfer(&self, Session: &str, From: &str, To: &str) -> Result<()> {
        if self.SandboxBound(Session).await?
            || self.SandboxDevice(From).await?
            || self.SandboxDevice(To).await?
        {
            return Err(Denied());
        }
        Ok(())
    }
}
