use super::*;
use armillaryCore::gateway::selection::{ModelChoice, ModelSelection, SelectionIntent};

pub(crate) async fn load(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
) -> Result<ModelSelection> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT body FROM gatewayModelSelections WHERE id=?")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    decode(&body.ok_or_else(|| {
        Fault::new(
            "gateway.selectionMissing",
            "Model selection is not accepted",
        )
    })?)
}
fn authorityIntent(
    intent: &SelectionIntent,
    authority: &DispatchAuthority,
) -> Result<GatewayCallIntent> {
    if intent.owner != authority.owner {
        return Err(invalid("Model selection owner differs"));
    }
    Ok(GatewayCallIntent {
        callId: intent.id.clone(),
        owner: intent.owner.clone(),
        consumer: "modelSelection".into(),
        purpose: GatewayPurpose::Generate,
        requestDigest: intent.requestDigest.clone(),
        createdAtUnixMs: intent.createdAtUnixMs,
        executionFence: authority.fence.clone(),
    })
}
pub(super) async fn validateChoice(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    decision: &GatewayRouteDecision,
) -> Result<()> {
    if let Some(id) = &call.spec.selectionId {
        let record = load(transaction, id).await?;
        let choice = record
            .choice
            .as_ref()
            .ok_or_else(|| invalid("Selection is not frozen"))?;
        if record.intent.owner != call.spec.intent.owner
            || Some(&record.intent.route) != call.spec.route.as_ref()
            || record.ordinal != decision.selectionOrdinal
            || choice.target != decision.target
            || choice.candidates != decision.candidates
        {
            return Err(invalid("Attempt changed its accepted model-turn selection"));
        }
    }
    Ok(())
}
impl Store {
    pub async fn validateGatewayRouteSnapshot(
        &self,
        snapshot: &GatewayRouteSnapshot,
    ) -> Result<()> {
        validateSnapshot(snapshot)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        validatePublishedRoute(&mut transaction, snapshot).await
    }
    pub async fn modelSelection(&self, id: &str) -> Result<ModelSelection> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        load(&mut transaction, id).await
    }
    pub async fn acceptModelSelection(
        &self,
        intent: &SelectionIntent,
        authority: &DispatchAuthority,
    ) -> Result<ModelSelection> {
        if intent.id.is_empty()
            || intent.id.len() > 128
            || intent.slot.is_empty()
            || intent.slot.len() > 128
        {
            return Err(invalid("Invalid model selection identity"));
        }
        validateSnapshot(&intent.route)?;
        let owner = authorityIntent(intent, authority)?;
        validate("GatewayCallIntent", &json!(owner)).map_err(invalid)?;
        let mut immutable = json!(intent);
        immutable
            .as_object_mut()
            .expect("selection object")
            .remove("createdAtUnixMs");
        let request = bounded(&immutable, crate::limits::GATEWAY_RECORD_BYTES)?;
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        execution::authorize(&mut transaction, &owner, Some(&intent.route.route.id)).await?;
        if let Some(row) = sqlx::query("SELECT request,body FROM gatewayModelSelections WHERE id=?")
            .bind(&intent.id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
        {
            if row.get::<String, _>("request") != request {
                return Err(Fault::new(
                    "gateway.selectionConflict",
                    "Selection has a different accepted configuration",
                ));
            }
            return decode(row.get("body"));
        }
        validatePublishedRoute(&mut transaction, &intent.route).await?;
        let record = ModelSelection {
            intent: intent.clone(),
            ordinal: allocateRouteOrdinal(&mut transaction, &intent.route).await?,
            choice: None,
        };
        sqlx::query("INSERT INTO gatewayModelSelections(id,request,body) VALUES(?,?,?)")
            .bind(&intent.id)
            .bind(request)
            .bind(bounded(&record, crate::limits::GATEWAY_RECORD_BYTES)?)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(record)
    }
    pub async fn freezeModelSelection(
        &self,
        id: &str,
        choice: &ModelChoice,
        authority: &DispatchAuthority,
    ) -> Result<ModelSelection> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let mut record = load(&mut transaction, id).await?;
        execution::authorize(
            &mut transaction,
            &authorityIntent(&record.intent, authority)?,
            Some(&record.intent.route.route.id),
        )
        .await?;
        if record.choice.is_some() {
            return Ok(record);
        }
        let target = record
            .intent
            .route
            .targets
            .iter()
            .find(|target| targetIdentity(target) == choice.target)
            .ok_or_else(|| invalid("Selection target is outside its frozen route"))?;
        let policy = instancePolicy(target);
        let intent = authorityIntent(&record.intent, authority)?;
        let decision = GatewayRouteDecision {
            selectionId: Some(id.into()),
            callId: id.into(),
            attemptId: id.into(),
            consumer: intent.consumer.clone(),
            route: Some(version(
                &record.intent.route.route.id,
                record.intent.route.route.revision,
            )),
            policy: Some(version(
                &record.intent.route.policy.id,
                record.intent.route.policy.revision,
            )),
            target: choice.target.clone(),
            instancePolicy: Some(version(&policy.id, policy.revision)),
            selectionOrdinal: record.ordinal,
            candidates: choice.candidates.clone(),
            decidedAtUnixMs: choice.decidedAtUnixMs,
        };
        // Reuse the exact closure/evidence invariants; this does not create an attempt.
        validateDecision(
            &CallRecord {
                spec: CallSpec {
                    selectionId: Some(id.into()),
                    intent,
                    route: Some(record.intent.route.clone()),
                    fixedTarget: None,
                },
                ordinal: record.ordinal,
                workspaceId: None,
            },
            &decision,
        )?;
        currentTarget(&mut transaction, &decision).await?;
        record.choice = Some(choice.clone());
        sqlx::query("UPDATE gatewayModelSelections SET body=? WHERE id=?")
            .bind(bounded(&record, crate::limits::GATEWAY_RECORD_BYTES)?)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(record)
    }
}
