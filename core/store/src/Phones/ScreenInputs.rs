//! The input channel of a computer and the places of its screens, which hold
//! only for the input they were measured with.
use super::*;
use ArmillaryProtocol::{ScreenConfiguration, ScreenInput, ScreenInputRef, ScreenPlacementRecord};

fn Read(Row: &SqliteRow) -> Result<ScreenInput> {
    Ok(ScreenInput {
        DeviceId: Row.get("DeviceId"),
        NodeId: Row.get("NodeId"),
        Revision: Row.get::<i64, _>("Revision") as u64,
        Input: Decode(Row.get("Input"))?,
    })
}
pub(super) async fn List(
    Connection: &mut sqlx::SqliteConnection,
    Owner: &str,
) -> Result<Vec<ScreenInput>> {
    sqlx::query("SELECT DeviceId,NodeId,Revision,Input FROM ScreenInputs WHERE PrincipalId=? ORDER BY rowid")
        .bind(Owner)
        .fetch_all(Connection)
        .await
        .map_err(Database)?
        .iter()
        .map(Read)
        .collect()
}
impl Store {
    pub async fn ScreenInput(&self, Owner: &str, Wanted: &ScreenInputRef) -> Result<ScreenInput> {
        sqlx::query("SELECT DeviceId,NodeId,Revision,Input FROM ScreenInputs WHERE PrincipalId=? AND DeviceId=? AND Revision=?")
            .bind(Owner)
            .bind(&Wanted.DeviceId)
            .bind(Wanted.Revision as i64)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .as_ref()
            .map(Read)
            .ok_or_else(Stale)?
    }
    /// Revision zero adds the computer's input. Any other names the one it replaces.
    /// The measured places stay while the module stays the same.
    pub async fn AssignScreenInput(
        &self,
        Owner: &str,
        mut Target: ScreenInput,
        Registration: &str,
    ) -> Result<ScreenInput> {
        let Prior = Target.Revision;
        Target.Revision = Prior.checked_add(1).ok_or_else(Stale)?;
        let Query = if Prior == 0 {
            "INSERT INTO ScreenInputs(Revision,NodeId,Driver,Endpoint,Input,PrincipalId,DeviceId) SELECT ?1,?2,?3,?4,?5,?6,?7
             WHERE EXISTS(SELECT 1 FROM Devices WHERE PrincipalId=?6 AND Id=?2 AND RevokedAt IS NULL AND json_extract(Capabilities,'$.ScreenRegistration')=?8)
             AND (EXISTS(SELECT 1 FROM Devices WHERE PrincipalId=?6 AND Id=?7 AND RevokedAt IS NULL) OR EXISTS(SELECT 1 FROM ScreenDevices WHERE PrincipalId=?6 AND Id=?7))"
        } else {
            "UPDATE ScreenInputs SET Revision=?1,NodeId=?2,Driver=?3,Endpoint=?4,Input=?5
             WHERE PrincipalId=?6 AND DeviceId=?7 AND Revision=?1-1
             AND EXISTS(SELECT 1 FROM Devices WHERE PrincipalId=?6 AND Id=?2 AND RevokedAt IS NULL AND json_extract(Capabilities,'$.ScreenRegistration')=?8)"
        };
        let mut Transaction = BeginImmediate(&self.Pool).await.map_err(Database)?;
        // The update makes the database forget them, whatever module it names.
        let Kept: Vec<(String, String)> = sqlx::query_as("SELECT d.TargetId,json_set(d.Placement,'$.InputRevision',?6) FROM DeviceScreens d
             JOIN ScreenInputs i USING(PrincipalId,DeviceId,NodeId)
             WHERE PrincipalId=?1 AND DeviceId=?2 AND NodeId=?3 AND i.Driver=?4 AND i.Endpoint=?5 AND i.Revision=?6-1 AND d.Placement IS NOT NULL")
            .bind(Owner)
            .bind(&Target.DeviceId)
            .bind(&Target.NodeId)
            .bind(&Target.Input.Driver)
            .bind(&Target.Input.Endpoint)
            .bind(Target.Revision as i64)
            .fetch_all(&mut *Transaction)
            .await
            .map_err(Database)?;
        let Change = sqlx::query(Query)
            .bind(Target.Revision as i64)
            .bind(&Target.NodeId)
            .bind(&Target.Input.Driver)
            .bind(&Target.Input.Endpoint)
            .bind(Encode(&Target.Input)?)
            .bind(Owner)
            .bind(&Target.DeviceId)
            .bind(Registration)
            .execute(&mut *Transaction)
            .await
            .map_err(|Error| {
                // The module, or this computer's place for one, is taken.
                if Error
                    .as_database_error()
                    .is_some_and(|Cause| Cause.is_unique_violation())
                {
                    Busy()
                } else {
                    Database(Error)
                }
            })?;
        if Change.rows_affected() != 1 {
            return Err(Stale());
        }
        for (Screen, Placement) in Kept {
            sqlx::query("UPDATE DeviceScreens SET Placement=? WHERE PrincipalId=? AND TargetId=? AND DeviceId=?")
                .bind(Placement)
                .bind(Owner)
                .bind(Screen)
                .bind(&Target.DeviceId)
                .execute(&mut *Transaction)
                .await
                .map_err(Database)?;
        }
        Transaction.commit().await.map_err(Database)?;
        Ok(Target)
    }
    pub async fn RemoveScreenInput(&self, Owner: &str, Wanted: &ScreenInputRef) -> Result<()> {
        let Change = sqlx::query(
            "DELETE FROM ScreenInputs WHERE PrincipalId=? AND DeviceId=? AND Revision=?",
        )
        .bind(Owner)
        .bind(&Wanted.DeviceId)
        .bind(Wanted.Revision as i64)
        .execute(&self.Pool)
        .await
        .map_err(Database)?;
        if Change.rows_affected() != 1 {
            return Err(Stale());
        }
        Ok(())
    }
    /// The screens of the input's computer that the input's own node captures.
    pub async fn MeasurableScreens(
        &self,
        Owner: &str,
        Input: &ScreenInput,
    ) -> Result<Vec<ScreenConfiguration>> {
        sqlx::query("SELECT c.Configuration FROM DeviceScreens d JOIN ScreenConfigurations c USING(PrincipalId,TargetId,BindingRevision)
            WHERE d.PrincipalId=? AND d.DeviceId=? AND d.NodeId=? ORDER BY c.rowid LIMIT 16")
            .bind(Owner)
            .bind(&Input.DeviceId)
            .bind(&Input.NodeId)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?
            .iter()
            .map(|Row| Decode(Row.get("Configuration")))
            .collect()
    }
    /// Replaces every earlier place measured on that node, so a screen that
    /// could not be measured this time has none.
    pub async fn RecordPlacements(
        &self,
        Owner: &str,
        Input: &ScreenInput,
        Items: &[ScreenPlacementRecord],
    ) -> Result<()> {
        self.Place(Owner, Input, Items, true).await
    }
    /// Records the places the system told. Every other screen keeps its own.
    pub async fn LocateScreens(
        &self,
        Owner: &str,
        Input: &ScreenInput,
        Items: &[ScreenPlacementRecord],
    ) -> Result<()> {
        self.Place(Owner, Input, Items, false).await
    }
    async fn Place(
        &self,
        Owner: &str,
        Input: &ScreenInput,
        Items: &[ScreenPlacementRecord],
        Anew: bool,
    ) -> Result<()> {
        let mut Transaction = BeginImmediate(&self.Pool).await.map_err(Database)?;
        let Current: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM ScreenInputs WHERE PrincipalId=? AND DeviceId=? AND NodeId=? AND Revision=?)")
            .bind(Owner)
            .bind(&Input.DeviceId)
            .bind(&Input.NodeId)
            .bind(Input.Revision as i64)
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Database)?;
        if !Current {
            return Err(Stale());
        }
        sqlx::query("UPDATE DeviceScreens SET Placement=NULL WHERE ? AND PrincipalId=? AND DeviceId=? AND NodeId=?")
            .bind(Anew)
            .bind(Owner)
            .bind(&Input.DeviceId)
            .bind(&Input.NodeId)
            .execute(&mut *Transaction)
            .await
            .map_err(Database)?;
        for Item in Items {
            if Item.Placement.InputRevision != Input.Revision {
                return Err(Stale());
            }
            let Change = sqlx::query("UPDATE DeviceScreens SET Placement=?1 WHERE PrincipalId=?2 AND TargetId=?3 AND DeviceId=?4 AND NodeId=?5
                AND EXISTS(SELECT 1 FROM ScreenConfigurations c WHERE c.PrincipalId=?2 AND c.TargetId=?3 AND c.BindingRevision=DeviceScreens.BindingRevision AND c.Revision=?6)")
                .bind(Encode(&Item.Placement)?)
                .bind(Owner)
                .bind(&Item.TargetId)
                .bind(&Input.DeviceId)
                .bind(&Input.NodeId)
                .bind(Item.Revision as i64)
                .execute(&mut *Transaction)
                .await
                .map_err(Database)?;
            if Change.rows_affected() != 1 {
                return Err(Stale());
            }
        }
        Transaction.commit().await.map_err(Database)
    }
}
