//! Execution identity and one retained interaction. Neither transaction dispatches effects.
use super::*;
use serde::Serialize;

fn bounded<T: Serialize>(name: &str, value: &T, limit: u64) -> Result<String> {
    let encoded = encode(value)?;
    if encoded.len() > limit as usize {
        return Err(Fault::new(
            "job.bindingLimit",
            "Job checkpoint exceeds its limit",
        ));
    }
    ValidateDocument(name, &serde_json::from_str(&encoded).map_err(database)?)
        .map_err(|error| Fault::new("job.binding", error))?;
    Ok(encoded)
}

fn admitsInput(job: &SqliteRow) -> bool {
    job.get::<String, _>("State") == "running"
        && job.get::<i64, _>("CancelRequested") == 0
        && job.get::<String, _>("OwnerState") == "active"
        && !matches!(
            job.get::<String, _>("ParentState").as_str(),
            "failed" | "cancelled"
        )
}

fn interactionReceipt(encoded: &str) -> Result<JobInteractionReceipt> {
    if encoded.len() > LimitJobObservationBytes as usize {
        return Err(Fault::new(
            "job.bindingLimit",
            "Stored receipt exceeds its limit",
        ));
    }
    let value: Value = decode(encoded)?;
    ValidateDocument("JobInteractionReceipt", &value).map_err(|error| Fault::new("job.binding", error))?;
    serde_json::from_value(value).map_err(database)
}

impl Store {
    pub async fn bindJob(&self, session: &str, id: &str, binding: &JobBinding) -> Result<()> {
        let encoded = bounded("JobBinding", binding, LimitJobBindingBytes)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT Preview FROM Jobs WHERE SessionId=? AND Id=? AND State='running' AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State='active') AND EXISTS(SELECT 1 FROM Runs WHERE Id=Jobs.RunId AND State IN ('running','awaitingPermission','completed'))")
            .bind(session).bind(id).fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(|| Fault::new("job.bindingConflict", "Only a running Job can bind its first execution"))?;
        let preview: JobToolPreview = decode(row.get("Preview"))?;
        let now = MemoryFederation::nowMs();
        if binding.executorDigest != preview.job.executorDigest
            || binding.expiresAt <= now
            || binding.expiresAt > now + preview.job.timeoutSeconds * 1000
        {
            return Err(Fault::new(
                "job.bindingConflict",
                "Binding does not match the approved executor",
            ));
        }
        let inserted = sqlx::query(
            "INSERT INTO JobBindings(JobId,Binding) VALUES(?,?) ON CONFLICT DO NOTHING",
        )
        .bind(id)
        .bind(encoded)
        .execute(&mut **transaction)
        .await
        .map_err(database)?
        .rows_affected();
        if inserted != 1 {
            return Err(Fault::new(
                "job.bindingConflict",
                "An execution is already bound",
            ));
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }

    pub async fn jobBinding(&self, session: &str, id: &str) -> Result<Option<JobBinding>> {
        self.job(session, id).await?;
        let encoded: Option<String> =
            sqlx::query_scalar("SELECT Binding FROM JobBindings WHERE JobId=?")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        encoded
            .map(|encoded| {
                if encoded.len() > LimitJobBindingBytes as usize {
                    return Err(Fault::new(
                        "job.bindingLimit",
                        "Stored binding exceeds its limit",
                    ));
                }
                let value: Value = decode(&encoded)?;
                ValidateDocument("JobBinding", &value).map_err(|error| Fault::new("job.binding", error))?;
                serde_json::from_value(value).map_err(database)
            })
            .transpose()
    }

    pub async fn boundJobs(&self) -> Result<Vec<JobSummary>> {
        let rows = sqlx::query("SELECT Jobs.* FROM Jobs JOIN JobBindings ON JobBindings.JobId=Jobs.Id WHERE State='reconcileRequired' ORDER BY Ordinal")
            .fetch_all(&self.pool).await.map_err(database)?;
        rows.iter().map(Jobs::summary).collect()
    }

    pub async fn adoptJob(&self, session: &str, id: &str) -> Result<JobView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated = sqlx::query("UPDATE Jobs SET State='running',Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND State='reconcileRequired' AND EXISTS(SELECT 1 FROM JobBindings WHERE JobId=Jobs.Id) AND EXISTS(SELECT 1 FROM JobExecutionPermits WHERE JobId=Jobs.Id)")
            .bind(id).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if updated != 1 {
            return Err(Fault::new("job.adoption", "Job cannot be adopted"));
        }
        let view = Jobs::stateEvent(&mut transaction, id).await?;
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }

    /// Reserve before sending. Exact pending retries may recover the executor's retained receipt.
    pub async fn beginJobInteraction(
        &self,
        session: &str,
        actor: &str,
        preview: &JobInteractionToolPreview,
    ) -> Result<Option<JobInteractionReceipt>> {
        ArmillaryCore::validatePreview(&ToolPreview::JobInteraction(preview.clone()))?;
        let encoded = bounded(
            "JobInteractionToolPreview",
            preview,
            LimitJobInteractionBytes,
        )?;
        let plan = &preview.jobInteraction;
        let sequence: i64 = plan
            .request
            .sequence
            .parse()
            .map_err(|_| Fault::new("job.interactionConflict", "Invalid sequence"))?;
        if sequence > LimitJobInteractions as i64 {
            return Err(Fault::new(
                "job.interactionConflict",
                "Job interaction limit reached",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let job = sqlx::query("SELECT Jobs.State,Jobs.CancelRequested,JobBindings.Binding,Sessions.State AS OwnerState,Runs.State AS ParentState FROM Jobs JOIN JobBindings ON JobBindings.JobId=Jobs.Id JOIN Sessions ON Sessions.Id=Jobs.SessionId JOIN Runs ON Runs.Id=Jobs.RunId WHERE Jobs.Id=? AND Jobs.SessionId=?")
            .bind(&plan.jobId).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(|| Fault::new("job.bindingMissing", "Job has no execution binding"))?;
        let binding: Value = decode(job.get("Binding"))?;
        ValidateDocument("JobBinding", &binding).map_err(|error| Fault::new("job.binding", error))?;
        if digest(&ArmillaryCore::StableJson::toVec(&binding).map_err(database)?)
            != plan.bindingDigest
        {
            return Err(Fault::new(
                "job.bindingConflict",
                "Execution changed since preparation",
            ));
        }
        let previous = sqlx::query("SELECT * FROM JobInteractions WHERE JobId=?")
            .bind(&plan.jobId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        let last = if let Some(previous) = &previous {
            let last: i64 = previous.get("Sequence");
            if last == sequence {
                if previous.get::<String, _>("Actor") != actor
                    || previous.get::<String, _>("Preview") != encoded
                {
                    return Err(Fault::new(
                        "job.interactionConflict",
                        "Sequence belongs to another intent",
                    ));
                }
                if let Some(value) = previous.get::<Option<String>, _>("Receipt") {
                    let receipt = interactionReceipt(&value)?;
                    if receipt.preview != ToolPreview::JobInteraction(preview.clone()) {
                        return Err(Fault::new(
                            "job.interactionConflict",
                            "Stored receipt names another intent",
                        ));
                    }
                    return Ok(Some(receipt));
                }
                if !admitsInput(&job) {
                    return Err(Fault::new(
                        "job.interactionPending",
                        "Stopped owner cannot retry an unresolved input",
                    ));
                }
                return Ok(None);
            }
            if previous.get::<Option<String>, _>("Receipt").is_none() {
                return Err(Fault::new(
                    "job.interactionPending",
                    "Previous input has no durable receipt",
                ));
            }
            last
        } else {
            0
        };
        if sequence != last + 1 || !admitsInput(&job) {
            return Err(Fault::new(
                "job.interactionConflict",
                "Job state or sequence does not admit input",
            ));
        }
        sqlx::query("INSERT INTO JobInteractions(JobId,Sequence,Actor,Preview,DirectActor) VALUES(?,?,?,?,?) ON CONFLICT(JobId) DO UPDATE SET Sequence=excluded.Sequence,Actor=excluded.Actor,Preview=excluded.Preview,DirectActor=excluded.DirectActor,Receipt=NULL")
            .bind(&plan.jobId).bind(sequence).bind(actor).bind(encoded).bind(commandActor().as_ref().map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.job.interactionRequested",
            json!({"jobId":plan.jobId,"sequence":plan.request.sequence}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(None)
    }

    pub async fn finishJobInteraction(
        &self,
        actor: &str,
        receipt: &JobInteractionReceipt,
        origin: Option<(&ArmillaryCore::SessionContext, &ToolCall)>,
    ) -> Result<()> {
        let encoded = bounded(
            "JobInteractionReceipt",
            receipt,
            LimitJobObservationBytes,
        )?;
        let ToolPreview::JobInteraction(preview) = &receipt.preview else {
            return Err(Fault::new(
                "job.interactionConflict",
                "Expected an interaction receipt",
            ));
        };
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated = sqlx::query("UPDATE JobInteractions SET Receipt=? WHERE JobId=? AND Actor=? AND Preview=? AND (Receipt IS NULL OR Receipt=?)")
            .bind(&encoded).bind(&preview.jobInteraction.jobId).bind(actor).bind(encode(preview)?).bind(&encoded)
            .execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if updated != 1 {
            return Err(Fault::new(
                "job.interactionConflict",
                "Interaction receipt does not match the retained intent",
            ));
        }
        if let Some((context, call)) = origin {
            let session: String = sqlx::query_scalar("SELECT SessionId FROM Jobs WHERE Id=?")
                .bind(&preview.jobInteraction.jobId)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
            if session != context.sessionId {
                return Err(Fault::new(
                    "job.interactionConflict",
                    "Tool result belongs to another Session",
                ));
            }
            saveResultTransaction(
                &mut transaction,
                &context.sessionId,
                &context.runId,
                &ArmillaryCore::jobInteractionResult(call, receipt.clone()),
            )
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn storedReceiptRejectsUnknownFieldsBeforeTypedDecode() {
        let value = json!({"preview":{"kind":"jobInteraction","digest":"a".repeat(64),"jobInteraction":{"jobId":"job","bindingDigest":"b".repeat(64),"request":{"sequence":"1","operation":{"kind":"input","data":"YQ=="}}}},"value":{"sequence":"1"}});
        assert!(interactionReceipt(&value.to_string()).is_ok());
        let mut extra = value.clone();
        extra["unexpected"] = json!(true);
        assert!(interactionReceipt(&extra.to_string()).is_err());
        let mut nested = value;
        nested["preview"]["jobInteraction"]["request"]["unexpected"] = json!(true);
        assert!(interactionReceipt(&nested.to_string()).is_err());
    }
}
