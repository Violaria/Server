use super::*;
use ArmillaryServerPorts::Gateway::Selection::{ModelChoice, ModelSelection, SelectionIntent};

pub(crate) async fn Load(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<ModelSelection> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayModelSelections WHERE Id=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Decode(&Body.ok_or_else(|| {
        Fault::New(
            "Gateway.SelectionMissing",
            "Model selection is not accepted",
        )
    })?)
}
fn AuthorityIntent(
    Intent: &SelectionIntent,
    Authority: &DispatchAuthority,
) -> Result<GatewayCallIntent> {
    if Intent.Owner != Authority.Owner {
        return Err(Invalid("Model selection owner differs"));
    }
    Ok(GatewayCallIntent {
        CallId: Intent.Id.clone(),
        Owner: Intent.Owner.clone(),
        Consumer: "ModelSelection".into(),
        Purpose: GatewayPurpose::Generate,
        RequestDigest: Intent.RequestDigest.clone(),
        CreatedAtUnixMs: Intent.CreatedAtUnixMs,
        ExecutionFence: Authority.Fence.clone(),
    })
}
pub(super) async fn ValidateChoice(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Decision: &GatewayRouteDecision,
) -> Result<()> {
    if let Some(Id) = &Call.Spec.SelectionId {
        let Record = Load(Transaction, Id).await?;
        let Choice = Record
            .Choice
            .as_ref()
            .ok_or_else(|| Invalid("Selection is not frozen"))?;
        if Record.Intent.Owner != Call.Spec.Intent.Owner
            || Some(&Record.Intent.Route) != Call.Spec.Route.as_ref()
            || Record.Ordinal != Decision.SelectionOrdinal
            || Choice.Target != Decision.Target
            || Choice.Candidates != Decision.Candidates
        {
            return Err(Invalid("Attempt changed its accepted model-turn selection"));
        }
    }
    Ok(())
}
impl Store {
    pub async fn ValidateGatewayRouteSnapshot(
        &self,
        Snapshot: &GatewayRouteSnapshot,
    ) -> Result<()> {
        ValidateSnapshot(Snapshot)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        ValidatePublishedRoute(&mut Transaction, Snapshot).await
    }
    pub async fn ModelSelection(&self, Id: &str) -> Result<ModelSelection> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Load(&mut Transaction, Id).await
    }
    pub async fn AcceptModelSelection(
        &self,
        Intent: &SelectionIntent,
        Authority: &DispatchAuthority,
    ) -> Result<ModelSelection> {
        if Intent.Id.is_empty()
            || Intent.Id.len() > 128
            || Intent.Slot.is_empty()
            || Intent.Slot.len() > 128
        {
            return Err(Invalid("Invalid model selection identity"));
        }
        ValidateSnapshot(&Intent.Route)?;
        let Owner = AuthorityIntent(Intent, Authority)?;
        ValidateDocument("GatewayCallIntent", &json!(Owner)).map_err(Invalid)?;
        let mut Immutable = json!(Intent);
        Immutable
            .as_object_mut()
            .expect("selection object")
            .remove("CreatedAtUnixMs");
        let Request = Bounded(&Immutable, crate::Limits::GatewayRecordBytes)?;
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        Execution::Authorize(&mut Transaction, &Owner, Some(&Intent.Route.Route.Id)).await?;
        if let Some(Row) = sqlx::query("SELECT Request,Body FROM GatewayModelSelections WHERE Id=?")
            .bind(&Intent.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
        {
            if Row.get::<String, _>("Request") != Request {
                return Err(Fault::New(
                    "Gateway.SelectionConflict",
                    "Selection has a different accepted configuration",
                ));
            }
            return Decode(Row.get("Body"));
        }
        ValidatePublishedRoute(&mut Transaction, &Intent.Route).await?;
        let Record = ModelSelection {
            Intent: Intent.clone(),
            Ordinal: AllocateRouteOrdinal(&mut Transaction, &Intent.Route).await?,
            Choice: None,
        };
        sqlx::query("INSERT INTO GatewayModelSelections(Id,Request,Body) VALUES(?,?,?)")
            .bind(&Intent.Id)
            .bind(Request)
            .bind(Bounded(&Record, crate::Limits::GatewayRecordBytes)?)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Record)
    }
    pub async fn FreezeModelSelection(
        &self,
        Id: &str,
        Choice: &ModelChoice,
        Authority: &DispatchAuthority,
    ) -> Result<ModelSelection> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let mut Record = Load(&mut Transaction, Id).await?;
        Execution::Authorize(
            &mut Transaction,
            &AuthorityIntent(&Record.Intent, Authority)?,
            Some(&Record.Intent.Route.Route.Id),
        )
        .await?;
        if Record.Choice.is_some() {
            return Ok(Record);
        }
        let Target = Record
            .Intent
            .Route
            .Targets
            .iter()
            .find(|Target| TargetIdentity(Target) == Choice.Target)
            .ok_or_else(|| Invalid("Selection target is outside its frozen route"))?;
        let Policy = InstancePolicy(Target);
        let Intent = AuthorityIntent(&Record.Intent, Authority)?;
        let Decision = GatewayRouteDecision {
            SelectionId: Some(Id.into()),
            CallId: Id.into(),
            AttemptId: Id.into(),
            Consumer: Intent.Consumer.clone(),
            Route: Some(Version(
                &Record.Intent.Route.Route.Id,
                Record.Intent.Route.Route.Revision,
            )),
            Policy: Some(Version(
                &Record.Intent.Route.Policy.Id,
                Record.Intent.Route.Policy.Revision,
            )),
            Target: Choice.Target.clone(),
            InstancePolicy: Some(Version(&Policy.Id, Policy.Revision)),
            SelectionOrdinal: Record.Ordinal,
            Candidates: Choice.Candidates.clone(),
            DecidedAtUnixMs: Choice.DecidedAtUnixMs,
        };
        // Reuse the exact closure/evidence invariants; this does not create an attempt.
        ValidateDecision(
            &CallRecord {
                Spec: CallSpec {
                    SelectionId: Some(Id.into()),
                    Intent,
                    Route: Some(Record.Intent.Route.clone()),
                    FixedTarget: None,
                },
                Ordinal: Record.Ordinal,
                WorkspaceId: None,
            },
            &Decision,
        )?;
        CurrentTarget(&mut Transaction, &Decision).await?;
        Record.Choice = Some(Choice.clone());
        sqlx::query("UPDATE GatewayModelSelections SET Body=? WHERE Id=?")
            .bind(Bounded(&Record, crate::Limits::GatewayRecordBytes)?)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Record)
    }
}
