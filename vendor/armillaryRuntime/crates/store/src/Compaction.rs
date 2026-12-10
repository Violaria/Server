use super::*;
use ArmillaryCore::Compaction::{sourceDigest, summaryMessage};

pub(crate) async fn latest(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<Option<(ContextCompaction, i64)>> {
    let row = sqlx::query("SELECT Body,ThroughOrdinal FROM ContextCompactions WHERE SessionId=? ORDER BY Ordinal DESC LIMIT 1")
        .bind(session).fetch_optional(&mut **transaction).await.map_err(database)?;
    row.map(|row| Ok((decode(row.get("Body"))?, row.get("ThroughOrdinal"))))
        .transpose()
}
/// The history a checkpoint begins with: its summary, then the task memo it
/// kept. The checkpoint never changes, so this prefix stays cacheable.
pub(crate) fn afterCompaction(checkpoint: &ContextCompaction) -> Vec<Message> {
    let mut messages = vec![summaryMessage(checkpoint)];
    if let Some(memo) = &checkpoint.taskMemo {
        messages.push(ArmillaryCore::TaskMemoCommands::message(&checkpoint.id, memo));
    }
    messages
}
pub(crate) async fn projection(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<Vec<Message>> {
    let checkpoint = latest(transaction, session).await?;
    let through = checkpoint.as_ref().map_or(0, |(_, ordinal)| *ordinal);
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM Messages WHERE SessionId=? AND Ordinal>? ORDER BY Ordinal",
    )
    .bind(session)
    .bind(through)
    .fetch_all(&mut **transaction)
    .await
    .map_err(database)?;
    let mut messages: Vec<_> = checkpoint
        .iter()
        .flat_map(|(checkpoint, _)| afterCompaction(checkpoint))
        .collect();
    for body in rows {
        messages.push(decode(&body)?);
    }
    Ok(messages)
}
async fn finishManual(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
) -> Result<()> {
    sqlx::query("UPDATE Runs SET State='completed',Error=NULL WHERE Id=?")
        .bind(run)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    eventTransaction(
        transaction,
        session,
        Some(run),
        None,
        "run.state",
        json!({"runId":run,"state":"completed","error":null}),
    )
    .await
}

impl StoreJournal {
    pub(crate) async fn reuseContextCheckpoint(&self, request: &CompactionReuse) -> Result<()> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let row = sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.runId).bind(&self.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        let sessionState: &str = row.get("SessionState");
        if row.get::<i64, _>("Cancelled") != 0 {
            return Err(Fault::cancelled());
        }
        if matches!(sessionState, "paused" | "pausing") {
            return Err(Fault::new(
                "compaction.paused",
                "Session paused before checkpoint reuse",
            ));
        }
        if sessionState != "active" || row.get::<&str, _>("State") != "running" {
            return Err(Fault::new(
                "compaction.state",
                "Checkpoint reuse requires a running Session",
            ));
        }
        let snapshot: SessionSnapshot = decode(row.get("Snapshot"))?;
        if snapshot.recipe.compaction.is_none() {
            return Err(Fault::new(
                "compaction.disabled",
                "Compaction is disabled for the Session",
            ));
        }
        let (checkpoint, _) = latest(&mut transaction, &self.sessionId)
            .await?
            .filter(|(checkpoint, _)| {
                checkpoint.id == request.checkpointId
                    && checkpoint.sourceDigest == request.sourceDigest
            })
            .ok_or_else(|| {
                Fault::new(
                    "compaction.stale",
                    "Selected Session checkpoint or digest has changed",
                )
            })?;
        eventTransaction(
            &mut transaction,
            &self.sessionId,
            Some(&self.runId),
            None,
            "extension.compaction.reused",
            json!({
                "checkpointId":checkpoint.id,"sourceDigest":checkpoint.sourceDigest,
                "throughMessageId":checkpoint.throughMessageId,
            }),
        )
        .await?;
        finishManual(&mut transaction, &self.sessionId, &self.runId).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub(crate) async fn commitContext(
        &self,
        checkpoint: &ContextCompaction,
        automatic: Option<&str>,
    ) -> Result<()> {
        ValidateDocument("ContextCompaction", &json!(checkpoint))
            .map_err(|error| Fault::new("compaction.invalid", error))?;
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let row = sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.runId).bind(&self.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        if matches!(row.get::<&str, _>("SessionState"), "paused" | "pausing")
            && row.get::<i64, _>("Cancelled") == 0
        {
            return Err(Fault::new(
                "compaction.paused",
                "Session paused before checkpoint commit",
            ));
        }
        if row.get::<i64, _>("Cancelled") != 0 || row.get::<String, _>("SessionState") != "active" {
            return Err(Fault::cancelled());
        }
        if row.get::<String, _>("State") != "running"
            || checkpoint.sessionId != self.sessionId
            || checkpoint.runId != self.runId
        {
            return Err(Fault::new(
                "compaction.state",
                "Compaction does not own the running Session",
            ));
        }
        if !matches!(
            (automatic, checkpoint.trigger.as_deref()),
            (Some(_), Some("automatic")) | (None, None | Some("idle"))
        ) {
            return Err(Fault::new(
                "compaction.state",
                "Checkpoint origin differs from operation",
            ));
        }
        let mut attempt = if let Some(id) = automatic {
            let attempt = AutomaticCompaction::attempt(&mut transaction, &self.runId, id).await?;
            if attempt.modelSelectionId != checkpoint.modelSelectionId
                || attempt.state != "started"
                || attempt.sourceDigest != checkpoint.sourceDigest
                || checkpoint.summaryOutputTokens > attempt.reservedOutputTokens
            {
                return Err(Fault::new(
                    "compaction.attempt",
                    "Checkpoint does not match its reserved sampling",
                ));
            }
            Some(attempt)
        } else {
            None
        };
        let prior = latest(&mut transaction, &self.sessionId).await?;
        let source = projection(&mut transaction, &self.sessionId).await?;
        if checkpoint.sourceDigest != sourceDigest(&source)
            || checkpoint.parentId.as_deref()
                != prior
                    .as_ref()
                    .map(|(priorCheckpoint, _)| priorCheckpoint.id.as_str())
        {
            return Err(Fault::new(
                "compaction.stale",
                "Context changed before compaction commit",
            ));
        }
        let index = source
            .iter()
            .position(|message| message.id == checkpoint.throughMessageId)
            .ok_or_else(|| {
                Fault::new(
                    "compaction.boundary",
                    "Compaction boundary is not in the current projection",
                )
            })?;
        if checkpoint.summarizedMessages != index as u64 + 1
            || checkpoint.retainedMessages != (source.len() - index - 1) as u64
        {
            return Err(Fault::new(
                "compaction.boundary",
                "Compaction counts disagree with its boundary",
            ));
        }
        let original: SessionSnapshot = decode(row.get("Snapshot"))?;
        let frozen = selectedSnapshot(
            &mut transaction,
            &original,
            &self.sessionId,
            &self.runId,
            checkpoint.modelSelectionId.as_deref(),
        )
        .await?;
        if checkpoint.modelSelectionId.is_some() {
            for measurement in [&checkpoint.before, &checkpoint.after] {
                if measurement.binding
                    != ArmillaryCore::Gateway::Snapshot::version(
                        &frozen.binding.id,
                        frozen.binding.revision,
                    )
                    || measurement.configuredContextTokens != frozen.binding.contextTokens
                {
                    return Err(Fault::new(
                        "compaction.selection",
                        "Measurement differs from selected model",
                    ));
                }
            }
        }
        let summarizer = match checkpoint.summarySelectionId.as_deref() {
            Some(selection) => {
                selectedSnapshot(
                    &mut transaction,
                    &original,
                    &self.sessionId,
                    &self.runId,
                    Some(selection),
                )
                .await?
            }
            None => frozen.clone(),
        };
        ArmillaryCore::ChunkedCompaction::validateEvidence(
            &summarizer,
            checkpoint,
            &source[..=index],
        )?;
        let rows = sqlx::query(
            "SELECT Ordinal,Body FROM Messages WHERE SessionId=? AND Ordinal>? ORDER BY Ordinal",
        )
        .bind(&self.sessionId)
        .bind(prior.as_ref().map_or(0, |(_, ordinal)| *ordinal))
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        let mut boundary = None;
        for row in rows {
            let message: Message = decode(row.get("Body"))?;
            if message.id == checkpoint.throughMessageId {
                boundary = Some(row.get::<i64, _>("Ordinal"));
                break;
            }
        }
        let boundary = boundary.ok_or_else(|| {
            Fault::new(
                "compaction.boundary",
                "Compaction must cover new original history",
            )
        })?;
        let usage = sqlx::query("SELECT coalesce(sum(OutputTokens),0) AS Used,coalesce(sum(CASE WHEN OutputTokens IS NULL THEN 1 ELSE 0 END),0) AS Unknown FROM BudgetSamples WHERE Owner=? AND Kind='summary'")
            .bind(format!("run:{}",self.runId)).fetch_one(&mut **transaction).await.map_err(database)?;
        // Automatic Runs may have several summary scopes. Each scope is checked
        // below; a manual checkpoint must cover its own confirmed sampling only.
        if automatic.is_none()
            && (usage.get::<i64, _>("Used") as u64 != checkpoint.summaryOutputTokens
                || usage.get::<i64, _>("Unknown") != 0)
        {
            return Err(Fault::new(
                "compaction.usage",
                "Checkpoint has no matching confirmed summary usage",
            ));
        }
        // The checkpoint keeps the task memo as the model sees it now.
        let mut checkpoint = checkpoint.clone();
        checkpoint.taskMemo = crate::StoredTaskMemos::latest(&mut transaction, &self.sessionId)
            .await?
            .map(|memo| ArmillaryCore::TaskMemoCommands::modelCopy(&memo));
        let checkpoint = &checkpoint;
        sqlx::query("INSERT INTO ContextCompactions(Id,SessionId,RunId,ThroughOrdinal,Body) VALUES(?,?,?,?,?)")
            .bind(&checkpoint.id).bind(&self.sessionId).bind(&self.runId).bind(boundary).bind(encode(checkpoint)?).execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(
            &mut transaction,
            &self.sessionId,
            Some(&self.runId),
            None,
            "extension.compaction.committed",
            json!(checkpoint),
        )
        .await?;
        sqlx::query("UPDATE AutomaticCompactionState SET ConsecutiveFailures=0 WHERE SessionId=?")
            .bind(&self.sessionId)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        if let Some(attempt) = attempt.as_mut() {
            let account = format!("summary:{}", attempt.id);
            let cost = crate::Budgets::state(&mut transaction, &account).await?;
            if cost.ownTokens != checkpoint.summaryOutputTokens || cost.reservedTokens != 0 {
                return Err(Fault::new(
                    "compaction.usage",
                    "Summary checkpoint disagrees with confirmed sampling",
                ));
            }
            crate::Budgets::close(&mut transaction, &account).await?;
            attempt.state = "committed".into();
            attempt.chargedOutputTokens = checkpoint.summaryOutputTokens;
            AutomaticCompaction::save(&mut transaction, attempt).await?;
        } else {
            finishManual(&mut transaction, &self.sessionId, &self.runId).await?;
        }
        crate::SummaryJournal::finish(&mut transaction, &self.runId, checkpoint).await?;
        AutomaticCompaction::emitStatus(&mut transaction, &self.sessionId, &self.runId).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}

/// Resolve only a proven frozen turn choice; no configuration or health reselection.
pub(crate) async fn selectedSnapshot(
    transaction: &mut Transaction<'_, Sqlite>,
    original: &SessionSnapshot,
    session: &str,
    run: &str,
    selectionId: Option<&str>,
) -> Result<SessionSnapshot> {
    let mut frozen = original.clone();
    let invalid = || {
        Fault::new(
            "compaction.selection",
            "Compaction does not own its accepted model selection",
        )
    };
    let primary = ArmillaryCore::Gateway::Selection::routeFor(original);
    // A summary sampling selects on the frozen summary Route instead.
    if primary.is_some() || (selectionId.is_some() && original.summaryRoute.is_some()) {
        let selection =
            GatewayAccounting::Selection::load(transaction, selectionId.ok_or_else(invalid)?).await?;
        let route = [primary, original.summaryRoute.as_ref()]
            .into_iter()
            .flatten()
            .find(|route| selection.intent.route == **route)
            .ok_or_else(invalid)?;
        if !matches!(&selection.intent.owner,GatewayCallOwner::Run(owner) if owner.sessionId==session && owner.runId==run)
        {
            return Err(invalid());
        }
        let choice = selection.choice.as_ref().ok_or_else(invalid)?;
        let target = route
            .targets
            .iter()
            .find(|target| {
                ArmillaryCore::Gateway::Snapshot::targetIdentity(target) == choice.target
            })
            .ok_or_else(invalid)?;
        let GatewayFrozenTarget::Model(target) = target else {
            return Err(invalid());
        };
        frozen.binding = target.model.binding.clone();
        frozen.instance = target.model.instance.clone();
    } else if selectionId.is_some() {
        return Err(invalid());
    }
    Ok(frozen)
}
