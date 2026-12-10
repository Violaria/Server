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
    validate(name, &serde_json::from_str(&encoded).map_err(database)?)
        .map_err(|error| Fault::new("job.binding", error))?;
    Ok(encoded)
}

fn admitsInput(job: &SqliteRow) -> bool {
    job.get::<String, _>("state") == "running"
        && job.get::<i64, _>("cancelRequested") == 0
        && job.get::<String, _>("ownerState") == "active"
        && !matches!(
            job.get::<String, _>("parentState").as_str(),
            "failed" | "cancelled"
        )
}

fn interactionReceipt(encoded: &str) -> Result<JobInteractionReceipt> {
    if encoded.len() > LIMIT_JOB_OBSERVATION_BYTES as usize {
        return Err(Fault::new(
            "job.bindingLimit",
            "Stored receipt exceeds its limit",
        ));
    }
    let value: Value = decode(encoded)?;
    validate("JobInteractionReceipt", &value).map_err(|error| Fault::new("job.binding", error))?;
    serde_json::from_value(value).map_err(database)
}

impl Store {
    pub async fn bindJob(&self, session: &str, id: &str, binding: &JobBinding) -> Result<()> {
        let encoded = bounded("JobBinding", binding, LIMIT_JOB_BINDING_BYTES)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT preview FROM jobs WHERE sessionId=? AND id=? AND state='running' AND cancelRequested=0 AND EXISTS(SELECT 1 FROM sessions WHERE id=jobs.sessionId AND state='active') AND EXISTS(SELECT 1 FROM runs WHERE id=jobs.runId AND state IN ('running','awaitingPermission','completed'))")
            .bind(session).bind(id).fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(|| Fault::new("job.bindingConflict", "Only a running Job can bind its first execution"))?;
        let preview: JobToolPreview = decode(row.get("preview"))?;
        let now = memoryFederation::nowMs();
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
            "INSERT INTO jobBindings(jobId,binding) VALUES(?,?) ON CONFLICT DO NOTHING",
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
            sqlx::query_scalar("SELECT binding FROM jobBindings WHERE jobId=?")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        encoded
            .map(|encoded| {
                if encoded.len() > LIMIT_JOB_BINDING_BYTES as usize {
                    return Err(Fault::new(
                        "job.bindingLimit",
                        "Stored binding exceeds its limit",
                    ));
                }
                let value: Value = decode(&encoded)?;
                validate("JobBinding", &value).map_err(|error| Fault::new("job.binding", error))?;
                serde_json::from_value(value).map_err(database)
            })
            .transpose()
    }

    pub async fn boundJobs(&self) -> Result<Vec<JobSummary>> {
        let rows = sqlx::query("SELECT jobs.* FROM jobs JOIN jobBindings ON jobBindings.jobId=jobs.id WHERE state='reconcileRequired' ORDER BY ordinal")
            .fetch_all(&self.pool).await.map_err(database)?;
        rows.iter().map(jobs::summary).collect()
    }

    pub async fn adoptJob(&self, session: &str, id: &str) -> Result<JobView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated = sqlx::query("UPDATE jobs SET state='running',error=NULL,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=? AND sessionId=? AND state='reconcileRequired' AND EXISTS(SELECT 1 FROM jobBindings WHERE jobId=jobs.id)")
            .bind(id).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if updated != 1 {
            return Err(Fault::new("job.adoption", "Job cannot be adopted"));
        }
        let view = jobs::stateEvent(&mut transaction, id).await?;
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
        armillaryCore::validatePreview(&ToolPreview::JobInteraction(preview.clone()))?;
        let encoded = bounded(
            "JobInteractionToolPreview",
            preview,
            LIMIT_JOB_INTERACTION_BYTES,
        )?;
        let plan = &preview.jobInteraction;
        let sequence: i64 = plan
            .request
            .sequence
            .parse()
            .map_err(|_| Fault::new("job.interactionConflict", "Invalid sequence"))?;
        if sequence > LIMIT_JOB_INTERACTIONS as i64 {
            return Err(Fault::new(
                "job.interactionConflict",
                "Job interaction limit reached",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let job = sqlx::query("SELECT jobs.state,jobs.cancelRequested,jobBindings.binding,sessions.state AS ownerState,runs.state AS parentState FROM jobs JOIN jobBindings ON jobBindings.jobId=jobs.id JOIN sessions ON sessions.id=jobs.sessionId JOIN runs ON runs.id=jobs.runId WHERE jobs.id=? AND jobs.sessionId=?")
            .bind(&plan.jobId).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(|| Fault::new("job.bindingMissing", "Job has no execution binding"))?;
        let binding: Value = decode(job.get("binding"))?;
        validate("JobBinding", &binding).map_err(|error| Fault::new("job.binding", error))?;
        if digest(&armillaryCore::stableJson::toVec(&binding).map_err(database)?)
            != plan.bindingDigest
        {
            return Err(Fault::new(
                "job.bindingConflict",
                "Execution changed since preparation",
            ));
        }
        let previous = sqlx::query("SELECT * FROM jobInteractions WHERE jobId=?")
            .bind(&plan.jobId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        let last = if let Some(previous) = &previous {
            let last: i64 = previous.get("sequence");
            if last == sequence {
                if previous.get::<String, _>("actor") != actor
                    || previous.get::<String, _>("preview") != encoded
                {
                    return Err(Fault::new(
                        "job.interactionConflict",
                        "Sequence belongs to another intent",
                    ));
                }
                if let Some(value) = previous.get::<Option<String>, _>("receipt") {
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
            if previous.get::<Option<String>, _>("receipt").is_none() {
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
        sqlx::query("INSERT INTO jobInteractions(jobId,sequence,actor,preview,directActor) VALUES(?,?,?,?,?) ON CONFLICT(jobId) DO UPDATE SET sequence=excluded.sequence,actor=excluded.actor,preview=excluded.preview,directActor=excluded.directActor,receipt=NULL")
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
        origin: Option<(&armillaryCore::SessionContext, &ToolCall)>,
    ) -> Result<()> {
        let encoded = bounded(
            "JobInteractionReceipt",
            receipt,
            LIMIT_JOB_OBSERVATION_BYTES,
        )?;
        let ToolPreview::JobInteraction(preview) = &receipt.preview else {
            return Err(Fault::new(
                "job.interactionConflict",
                "Expected an interaction receipt",
            ));
        };
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated = sqlx::query("UPDATE jobInteractions SET receipt=? WHERE jobId=? AND actor=? AND preview=? AND (receipt IS NULL OR receipt=?)")
            .bind(&encoded).bind(&preview.jobInteraction.jobId).bind(actor).bind(encode(preview)?).bind(&encoded)
            .execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if updated != 1 {
            return Err(Fault::new(
                "job.interactionConflict",
                "Interaction receipt does not match the retained intent",
            ));
        }
        if let Some((context, call)) = origin {
            let session: String = sqlx::query_scalar("SELECT sessionId FROM jobs WHERE id=?")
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
                &armillaryCore::jobInteractionResult(call, receipt.clone()),
            )
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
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
