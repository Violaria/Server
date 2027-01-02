use super::*;
use ArmillaryProtocol::{
    ScreenAssignment, ScreenConfiguration, ScreenDevice, ScreenRead, ScreenTargets,
};

impl Store {
    pub async fn ScreenRegistration(&self, Owner: &str, Node: &str) -> Result<String> {
        let Registration:Option<String>=sqlx::query_scalar(&format!("SELECT json_extract(Capabilities,'$.ScreenRegistration') FROM Devices WHERE PrincipalId=? AND Id=? AND ({})='Active'",crate::Devices::Membership))
            .bind(Owner).bind(Node).fetch_optional(&self.Pool).await.map_err(Database)?.flatten();
        Registration.ok_or_else(Stale)
    }

    pub async fn ScreenConfiguration(
        &self,
        Owner: &str,
        Target: &str,
        Binding: u64,
    ) -> Result<Option<ScreenConfiguration>> {
        let Row = sqlx::query("SELECT Revision,Configuration FROM ScreenConfigurations WHERE PrincipalId=? AND TargetId=? AND BindingRevision=?")
            .bind(Owner).bind(Target).bind(Binding as i64).fetch_optional(&self.Pool).await.map_err(Database)?;
        let Some(Row) = Row else { return Ok(None) };
        let Configuration: ScreenConfiguration = Decode(Row.get("Configuration"))?;
        if Configuration.TargetId != Target
            || Configuration.BindingRevision != Binding
            || Configuration.Revision != Row.get::<i64, _>("Revision") as u64
        {
            return Err(Stale());
        }
        ArmillaryProtocol::ValidateDocument(
            "ScreenConfiguration",
            &serde_json::json!(Configuration),
        )
        .map_err(|_| Stale())?;
        Ok(Some(Configuration))
    }

    pub async fn ConfigureScreen(
        &self,
        Owner: &str,
        Config: ScreenConfiguration,
    ) -> Result<ScreenConfiguration> {
        let mut Transaction = BeginImmediate(&self.Pool).await.map_err(Database)?;
        let Ready:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Phones WHERE PrincipalId=? AND PhoneId=? AND Revision=? AND State='Active' AND Control='Ready' AND Outcome NOT IN ('Unknown','Pending') AND LeaseOwner IS NULL AND Changing IS NULL)")
            .bind(Owner).bind(&Config.TargetId).bind(Config.BindingRevision as i64).fetch_one(&mut *Transaction).await.map_err(Database)?;
        if !Ready {
            return Err(Busy());
        }
        let Saved = SaveScreen(&mut Transaction, Owner, Config).await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(Saved)
    }

    pub async fn RegisterScreenDevice(&self, Owner: &str, Name: &str) -> Result<ScreenDevice> {
        let Name = Name.trim();
        if Name.is_empty() {
            return Err(Stale());
        }
        let Device = ScreenDevice {
            Id: uuid::Uuid::new_v4().to_string(),
            Name: Name.to_owned(),
        };
        let Change=sqlx::query("INSERT INTO ScreenDevices(Id,PrincipalId,Name) SELECT ?,?,? WHERE NOT EXISTS(SELECT 1 FROM Devices WHERE PrincipalId=? AND Name=?) AND (SELECT count(*) FROM ScreenDevices WHERE PrincipalId=?)<1024 ON CONFLICT DO NOTHING")
          .bind(&Device.Id).bind(Owner).bind(Name).bind(Owner).bind(Name).bind(Owner).execute(&self.Pool).await.map_err(Database)?;
        if Change.rows_affected() != 1 {
            return Err(Stale());
        }
        Ok(Device)
    }
    pub async fn ForgetScreenDevice(&self, Owner: &str, Id: &str) -> Result<()> {
        let Change=sqlx::query("DELETE FROM ScreenDevices WHERE PrincipalId=? AND Id=? AND NOT EXISTS(SELECT 1 FROM DeviceScreens WHERE DeviceId=?)").bind(Owner).bind(Id).bind(Id).execute(&self.Pool).await.map_err(Database)?;
        if Change.rows_affected() != 1 {
            return Err(Stale());
        }
        Ok(())
    }
    pub async fn ScreenTargets(&self, Owner: &str) -> Result<ScreenTargets> {
        let mut Snapshot = self.Pool.begin().await.map_err(Database)?;
        let Devices =
            sqlx::query("SELECT Id,Name FROM ScreenDevices WHERE PrincipalId=? ORDER BY Name")
                .bind(Owner)
                .fetch_all(&mut *Snapshot)
                .await
                .map_err(Database)?
                .iter()
                .map(|Row| ScreenDevice {
                    Id: Row.get("Id"),
                    Name: Row.get("Name"),
                })
                .collect();
        let mut Targets = vec![];
        let mut Pending = vec![];
        for Row in sqlx::query("SELECT c.Configuration,d.DeviceId,d.NodeId,d.Placement FROM ScreenConfigurations c LEFT JOIN DeviceScreens d USING(PrincipalId,TargetId,BindingRevision) WHERE c.PrincipalId=? AND c.TargetId GLOB 'screen-*' ORDER BY c.rowid")
            .bind(Owner).fetch_all(&mut *Snapshot).await.map_err(Database)?{
            let Configuration=Decode(Row.get("Configuration"))?;
            if let Some(DeviceId)=Row.get::<Option<String>,_>("DeviceId"){
                Targets.push(ScreenAssignment{Configuration,DeviceId,NodeId:Row.get("NodeId"),Placement:Placement(&Row)?});
            }else{Pending.push(Configuration)}
        }
        Ok(ScreenTargets {
            Devices,
            Targets,
            Pending,
            Inputs: ScreenInputs::List(&mut Snapshot, Owner).await?,
        })
    }
    pub async fn ScreenAssignment(
        &self,
        Owner: &str,
        Read: &ScreenRead,
    ) -> Result<ScreenAssignment> {
        let Row=sqlx::query("SELECT c.Configuration,d.DeviceId,d.NodeId,d.Placement FROM DeviceScreens d JOIN ScreenConfigurations c USING(PrincipalId,TargetId,BindingRevision)
             WHERE c.PrincipalId=? AND c.TargetId=? AND c.BindingRevision=? AND c.Revision=?
             AND (EXISTS(SELECT 1 FROM Devices WHERE Id=d.DeviceId AND PrincipalId=d.PrincipalId AND RevokedAt IS NULL)
                OR EXISTS(SELECT 1 FROM ScreenDevices WHERE Id=d.DeviceId AND PrincipalId=d.PrincipalId))")
            .bind(Owner).bind(&Read.TargetId).bind(Read.BindingRevision as i64).bind(Read.Revision as i64).fetch_optional(&self.Pool).await.map_err(Database)?.ok_or_else(Stale)?;
        Ok(ScreenAssignment {
            DeviceId: Row.get("DeviceId"),
            NodeId: Row.get("NodeId"),
            Configuration: Decode(Row.get("Configuration"))?,
            Placement: Placement(&Row)?,
        })
    }
    pub async fn RemoveScreen(&self, Owner: &str, Read: &ScreenRead) -> Result<()> {
        if !Read.TargetId.starts_with("screen-") {
            return Err(Stale());
        }
        let Change=sqlx::query("DELETE FROM ScreenConfigurations WHERE PrincipalId=? AND TargetId=? AND BindingRevision=? AND Revision=?")
            .bind(Owner).bind(&Read.TargetId).bind(Read.BindingRevision as i64).bind(Read.Revision as i64).execute(&self.Pool).await.map_err(Database)?;
        if Change.rows_affected() != 1 {
            return Err(Stale());
        }
        Ok(())
    }
    pub async fn AssignScreen(
        &self,
        Owner: &str,
        mut Target: ScreenAssignment,
        Registration: &str,
    ) -> Result<ScreenAssignment> {
        let mut Transaction = BeginImmediate(&self.Pool).await.map_err(Database)?;
        if Target.Configuration.Revision == 0 {
            Target.Configuration.TargetId = format!("screen-{}", uuid::Uuid::new_v4());
            Target.Configuration.BindingRevision = 1;
        }
        if !Target.Configuration.TargetId.starts_with("screen-") {
            return Err(Stale());
        }
        // The same picture of the same computer stays where it was measured.
        let Kept: Option<String> = sqlx::query_scalar("SELECT d.Placement FROM DeviceScreens d JOIN ScreenConfigurations c USING(PrincipalId,TargetId,BindingRevision)
            WHERE c.PrincipalId=? AND c.TargetId=? AND c.BindingRevision=? AND d.DeviceId=? AND d.NodeId=? AND json_extract(c.Configuration,'$.Source')=json(?)")
            .bind(Owner).bind(&Target.Configuration.TargetId).bind(Target.Configuration.BindingRevision as i64)
            .bind(&Target.DeviceId).bind(&Target.NodeId).bind(Encode(&Target.Configuration.Source)?)
            .fetch_optional(&mut *Transaction).await.map_err(Database)?.flatten();
        Target.Placement = Kept.as_deref().map(Decode).transpose()?;
        Target.Configuration = SaveScreen(&mut Transaction, Owner, Target.Configuration).await?;
        let Choice = &Target.Configuration;
        let Change=sqlx::query("INSERT OR IGNORE INTO DeviceScreens(PrincipalId,TargetId,BindingRevision,DeviceId,NodeId,Driver,Endpoint,Placement)
            SELECT ?,?,?,?,?,?,?,? WHERE EXISTS(SELECT 1 FROM Devices WHERE PrincipalId=? AND Id=? AND RevokedAt IS NULL AND json_extract(Capabilities,'$.ScreenRegistration')=?)
            AND (EXISTS(SELECT 1 FROM Devices WHERE PrincipalId=? AND Id=? AND RevokedAt IS NULL) OR EXISTS(SELECT 1 FROM ScreenDevices WHERE PrincipalId=? AND Id=?))
            AND (SELECT count(*) FROM ScreenConfigurations WHERE PrincipalId=? AND TargetId GLOB 'screen-*')<=1024
            ON CONFLICT(PrincipalId,TargetId,BindingRevision) DO UPDATE SET DeviceId=excluded.DeviceId,NodeId=excluded.NodeId,Driver=excluded.Driver,Endpoint=excluded.Endpoint,Placement=excluded.Placement")
            .bind(Owner).bind(&Choice.TargetId).bind(Choice.BindingRevision as i64).bind(&Target.DeviceId).bind(&Target.NodeId).bind(&Choice.Source.Driver).bind(&Choice.Source.Endpoint).bind(Kept)
            .bind(Owner).bind(&Target.NodeId).bind(Registration).bind(Owner).bind(&Target.DeviceId).bind(Owner).bind(&Target.DeviceId).bind(Owner)
            .execute(&mut *Transaction).await.map_err(|Error|if Error.as_database_error().is_some_and(|Cause|Cause.is_unique_violation()){Busy()}else{Database(Error)})?;
        if Change.rows_affected() != 1 {
            return Err(Busy());
        }
        Transaction.commit().await.map_err(Database)?;
        Ok(Target)
    }
}
fn Placement(Row: &SqliteRow) -> Result<Option<ArmillaryProtocol::ScreenPlacement>> {
    Row.get::<Option<String>, _>("Placement")
        .as_deref()
        .map(Decode)
        .transpose()
}
async fn SaveScreen(
    Connection: &mut sqlx::SqliteConnection,
    Owner: &str,
    mut Config: ScreenConfiguration,
) -> Result<ScreenConfiguration> {
    let Prior = Config.Revision;
    Config.Revision = Prior.checked_add(1).ok_or_else(Stale)?;
    ArmillaryProtocol::ValidateDocument("ScreenConfiguration", &serde_json::json!(Config))
        .map_err(|_| Stale())?;
    let Query = if Prior == 0 {
        "INSERT INTO ScreenConfigurations(Revision,Configuration,PrincipalId,TargetId,BindingRevision) VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING"
    } else {
        "UPDATE ScreenConfigurations SET Revision=?, Configuration=? WHERE PrincipalId=? AND TargetId=? AND BindingRevision=? AND Revision=?"
    };
    let mut Change = sqlx::query(Query)
        .bind(Config.Revision as i64)
        .bind(Encode(&Config)?)
        .bind(Owner)
        .bind(&Config.TargetId)
        .bind(Config.BindingRevision as i64);
    if Prior != 0 {
        Change = Change.bind(Prior as i64);
    }
    if Change
        .execute(Connection)
        .await
        .map_err(Database)?
        .rows_affected()
        != 1
    {
        return Err(Stale());
    }

    Ok(Config)
}
