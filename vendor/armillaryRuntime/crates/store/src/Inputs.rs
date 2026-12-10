use super::*;

fn inputRow(row: &SqliteRow) -> Result<SessionInput> {
    Ok(SessionInput {
        actor: row
            .get::<Option<&str>, _>("Actor")
            .map(decode)
            .transpose()?,
        id: row.get("Id"),
        sessionId: row.get("SessionId"),
        request: decode(&row.get::<String, _>("Request"))?,
        state: decode(&format!("\"{}\"", row.get::<String, _>("State")))?,
        createdAt: row.get("CreatedAt"),
        source: row
            .get::<Option<String>, _>("Source")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        runId: row.get("RunId"),
        messageId: row.get("MessageId"),
    })
}
impl Store {
    pub async fn input(&self, session: &str, id: &str) -> Result<SessionInput> {
        let row = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND Id=?")
            .bind(session)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("input.notFound", "Input does not exist in this Session"))?;
        inputRow(&row)
    }
    pub async fn inputs(&self, session: &str) -> Result<SessionInputList> {
        let view = self.session(session).await?;
        let pending = sqlx::query(
            "SELECT * FROM SessionInputs WHERE SessionId=? AND State='pending' ORDER BY Ordinal",
        )
        .bind(session)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(inputRow)
        .collect::<Result<Vec<_>>>()?;
        let recent = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND State!='pending' ORDER BY Ordinal DESC LIMIT 50")
            .bind(session).fetch_all(&self.pool).await.map_err(database)?.iter().map(inputRow).collect::<Result<Vec<_>>>()?;
        let blockedReason = if matches!(view.state, SessionState::Paused | SessionState::Pausing) {
            Some("session.paused".into())
        } else {
            sqlx::query_scalar("SELECT Reason FROM InputQueueBlocks WHERE SessionId=?")
                .bind(session)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?
        };
        Ok(SessionInputList {
            pending,
            recent,
            blockedReason,
        })
    }
    pub async fn lookupInput(
        &self,
        session: &str,
        key: &str,
        request: &SessionInputRequest,
    ) -> Result<Option<SessionInput>> {
        crate::requireIdempotencyKey(key)?;
        let row = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND IdemKey=?")
            .bind(session)
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?;
        row.map(|row| {
            let item = inputRow(&row)?;
            if &item.request != request {
                return Err(Fault::new(
                    "idempotency.conflict",
                    "Input key was used with a different request",
                ));
            }
            Ok(item)
        })
        .transpose()
    }
    pub async fn enqueueInput(
        &self,
        session: &str,
        key: &str,
        request: &SessionInputRequest,
    ) -> Result<SessionInput> {
        self.enqueueInputWithSnapshot(session, key, request, None, None)
            .await
    }
    pub async fn enqueueInputWithSnapshot(
        &self,
        session: &str,
        key: &str,
        request: &SessionInputRequest,
        current: Option<&SessionSnapshot>,
        caller: Option<&ArmillaryCore::Principals::Caller>,
    ) -> Result<SessionInput> {
        ValidateDocument(
            "SessionInputRequest",
            &serde_json::to_value(request).map_err(database)?,
        )
        .map_err(|error| Fault::new("request.invalid", error))?;
        if request.input.trim().is_empty()
            || request.input.len() > crate::Limits::SESSION_INPUT_BYTES
        {
            return Err(Fault::new(
                "input.invalid",
                format!(
                    "Input must be nonblank and at most {} UTF-8 bytes",
                    crate::Limits::SESSION_INPUT_BYTES
                ),
            ));
        }
        let guard = self.write.lock().await;
        if let Some(item) = self.lookupInput(session, key, request).await? {
            return Ok(item);
        }
        let pinned;
        let snapshot = match current {
            Some(snapshot) => snapshot,
            None => {
                pinned = self.sessionSnapshot(session).await?;
                &pinned
            }
        };
        ArmillaryCore::Skills::selected(
            snapshot,
            &request.input,
            request.skill.as_ref(),
            session,
            false,
        )?;
        let mut transaction = guard.begin(&self.pool).await.map_err(database)?;
        let state: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        match state.as_deref() {
            None => return Err(Fault::new("session.notFound", "Session does not exist")),
            Some("active" | "paused" | "pausing") => (),
            _ => {
                return Err(Fault::new(
                    "session.notActive",
                    "Session is closing or closed",
                ));
            }
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM SessionInputs WHERE SessionId=? AND State='pending'",
        )
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if count >= crate::Limits::SESSION_PENDING_INPUTS {
            return Err(capacity());
        }
        // Attachments are checked when queued so a foreign or unsupported artifact fails now, not at dispatch.
        crate::Artifacts::attachmentBlocks(&mut transaction, session, request.attachments.as_ref())
            .await?;
        let id = id();
        sqlx::query("INSERT INTO SessionInputs(Id,SessionId,IdemKey,Request,State,Actor,Authority,AdmittedAccess) VALUES(?,?,?,?,'pending',?5,?5,?6)")
            .bind(&id).bind(session).bind(key).bind(encode(request)?).bind(caller.map(|c| encode(&c.actor())).transpose()?).bind(caller.and_then(|c| c.access()).map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.input.accepted",
            json!({"inputId":id,"priority":request.priority}),
        )
        .await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.input(session, &id).await
    }
    pub async fn withdrawInput(&self, session: &str, id: &str) -> Result<SessionInput> {
        let guard = self.write.lock().await;
        let item = self.input(session, id).await?;
        if item.source.is_some() {
            return Err(Fault::new(
                "input.notEditable",
                "Producer notification cannot be restored as a human draft",
            ));
        }
        if item.state == InputState::Consumed {
            return Err(
                Fault::new("input.consumedConflict", "Input already belongs to a Run")
                    .param("input", serde_json::to_value(item).map_err(database)?),
            );
        }
        if item.state == InputState::Withdrawn {
            return Ok(item);
        }
        let mut transaction = guard.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE SessionInputs SET State='withdrawn' WHERE Id=?")
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.input.state",
            json!({"inputId":id,"state":"withdrawn"}),
        )
        .await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.input(session, id).await
    }
    pub async fn enqueueJobNotice(
        &self,
        session: &str,
        job: &str,
        now: u64,
        caller: &ArmillaryCore::Principals::Caller,
    ) -> Result<SessionInput> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT j.State,j.UpdatedAt,s.State AS SessionState FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId WHERE j.SessionId=? AND j.Id=?")
            .bind(session).bind(job).fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(|| Fault::new("job.notFound", "Job does not exist in this Session"))?;
        let state: String = row.get("State");
        if !matches!(
            state.as_str(),
            "completed" | "failed" | "interrupted" | "cancelled"
        ) {
            return Err(Fault::new(
                "job.state",
                "An unsettled Job cannot be added as a notification",
            ));
        }
        let key = format!(
            "job-notice:{}",
            ArmillaryCore::digest(
                &ArmillaryCore::StableJson::toVec(&json!([
                    job,
                    state,
                    row.get::<String, _>("UpdatedAt")
                ]))
                .expect("JSON"),
            )
        );
        let existing = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND IdemKey=?")
            .bind(session)
            .bind(&key)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        if let Some(existing) = existing {
            return inputRow(&existing);
        }
        if !matches!(
            row.get::<&str, _>("SessionState"),
            "active" | "paused" | "pausing"
        ) {
            return Err(Fault::new(
                "session.notActive",
                "Session is closing or closed",
            ));
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM SessionInputs WHERE SessionId=? AND State='pending'",
        )
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if count >= crate::Limits::SESSION_PENDING_INPUTS {
            return Err(capacity());
        }
        let identifier = id();
        let request = SessionInputRequest {
            input: format!("Job {job} reached the {state} state."),
            skill: None,
            attachments: None,
            priority: InputPriority::Later,
            compactionWindow: None,
            whenOnline: None,
        };
        let source = InputSource {
            kind: "jobNotice".into(),
            taskId: job.into(),
            nominalUnixMs: now,
        };
        sqlx::query("INSERT INTO SessionInputs(Id,SessionId,IdemKey,Request,State,Source,Actor,Authority,AdmittedAccess) VALUES(?,?,?,?,'pending',?5,?6,?6,?7)")
            .bind(&identifier).bind(session).bind(&key).bind(encode(&request)?).bind(encode(&source)?).bind(encode(&caller.actor())?).bind(caller.access().map(encode).transpose()?)
            .execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.input.accepted",
            json!({"inputId":identifier,"priority":"later","source":source}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        self.input(session, &identifier).await
    }
    /// Keep input ordering while batching only submissions with identical credential and grant ceilings.
    pub async fn nextInputBatch(
        &self,
        session: &str,
    ) -> Result<Option<(ArmillaryCore::Principals::Caller, Vec<SessionInput>)>> {
        let mut tx = self.pool.begin().await.map_err(database)?;
        let rows = sqlx::query("SELECT i.*,s.PrincipalId AS Owner,s.WorkspaceId,json_extract(s.Snapshot,'$.recipe.id') AS Recipe FROM SessionInputs i JOIN Sessions s ON s.Id=i.SessionId WHERE i.SessionId=? AND i.State='pending' ORDER BY i.Ordinal")
            .bind(session).fetch_all(&mut *tx).await.map_err(database)?;
        let Some(first) = rows.first() else {
            return Ok(None);
        };
        let caller = crate::RunEffects::sessionAuthority(&mut tx, first).await?;
        let same = |row: &SqliteRow| {
            ["Authority", "AdmittedAccess"]
                .iter()
                .all(|col| row.get::<Option<&str>, _>(*col) == first.get::<Option<&str>, _>(*col))
        };
        let items = rows
            .iter()
            .take_while(|row| same(row))
            .map(inputRow)
            .collect::<Result<Vec<_>>>()?;
        Ok(Some((caller, items)))
    }
    pub async fn inputSessions(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT s.Id FROM Sessions s WHERE s.State='active' AND EXISTS(SELECT 1 FROM SessionInputs i WHERE i.SessionId=s.Id AND i.State='pending') AND NOT EXISTS(SELECT 1 FROM InputQueueBlocks b WHERE b.SessionId=s.Id) ORDER BY s.rowid")
            .fetch_all(&self.pool).await.map_err(database)
    }
    pub async fn blockInputs(&self, session: &str, reason: Option<&str>) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let prior: Option<String> =
            sqlx::query_scalar("SELECT Reason FROM InputQueueBlocks WHERE SessionId=?")
                .bind(session)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if prior.as_deref() == reason {
            return Ok(());
        }
        if let Some(reason) = reason {
            sqlx::query("INSERT INTO InputQueueBlocks(SessionId,Reason) VALUES(?,?) ON CONFLICT(SessionId) DO UPDATE SET Reason=excluded.Reason").bind(session).bind(reason).execute(&mut **transaction).await.map_err(database)?;
        } else {
            sqlx::query("DELETE FROM InputQueueBlocks WHERE SessionId=?")
                .bind(session)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.input.blocked",
            json!({"reason":reason}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub(crate) async fn recoverInputs(&self) -> Result<()> {
        let sessions:Vec<String> = sqlx::query_scalar("SELECT s.Id FROM Sessions s WHERE s.State='active' AND EXISTS(SELECT 1 FROM SessionInputs i WHERE i.SessionId=s.Id AND i.State='pending' AND json_extract(i.Request,'$.whenOnline') IS NOT 1)")
            .fetch_all(&self.pool).await.map_err(database)?;
        for session in sessions {
            self.setSessionState(&session, SessionState::Paused).await?;
        }
        Ok(())
    }
    /// Whether the computer of a Session's folder is offline.
    pub async fn computerAway(&self, session: &str) -> Result<bool> {
        let computer: Option<String> = sqlx::query_scalar(
            "SELECT f.ComputerId FROM Folders f JOIN Sessions s ON s.WorkspaceId=f.Id WHERE s.Id=?",
        )
        .bind(session)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?;
        Ok(computer.is_some_and(|computer| !self.online(&computer)))
    }
    pub async fn acceptInputBatch(
        &self,
        session: &str,
        items: &[SessionInput],
    ) -> Result<(RunView, bool)> {
        let first = items
            .first()
            .ok_or_else(|| Fault::new("input.empty", "Input batch is empty"))?;
        self.acceptRunSelected(
            session,
            &format!("queue:{}", first.id),
            &RunRequest {
                controls: None,
                compaction: None,
                compactionWindow: first.request.compactionWindow.clone(),
                skill: first.request.skill.clone(),
                input: first.request.input.clone(),
                attachments: first.request.attachments.clone(),
                attemptOf: None,
                workflow: None,
            },
            RunAdmission {
                inputs: Some(items),
                ..RunAdmission::default()
            },
        )
        .await
    }
}

pub(super) async fn consumeInputTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    item: &SessionInput,
) -> Result<()> {
    let changed=sqlx::query("UPDATE SessionInputs SET State='consumed',RunId=? WHERE Id=? AND SessionId=? AND State='pending'")
        .bind(run).bind(&item.id).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if changed != 1 {
        return Err(Fault::new(
            "input.changedConflict",
            "Input batch changed before admission",
        ));
    }
    let mut message = textMessage("user", &item.request.input);
    message.blocks.extend(
        crate::Artifacts::attachmentBlocks(transaction, session, item.request.attachments.as_ref())
            .await?,
    );
    let frozen: String = sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
    message.skill = ArmillaryCore::Skills::selected(
        &decode(&frozen)?,
        &item.request.input,
        item.request.skill.as_ref(),
        session,
        item.source.is_some(),
    )?;
    message.id = item.id.clone();
    message.source = item.source.clone();
    messageTransaction(transaction, session, run, &message).await?;
    sqlx::query("UPDATE SessionInputs SET MessageId=? WHERE Id=?")
        .bind(&message.id)
        .bind(&item.id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    eventTransaction(
        transaction,
        session,
        Some(run),
        None,
        "extension.input.state",
        json!({"inputId":item.id,"state":"consumed","runId":run,"messageId":message.id}),
    )
    .await
}

pub(super) async fn withdrawPendingTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<()> {
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT Id FROM SessionInputs WHERE SessionId=? AND State='pending' ORDER BY Ordinal",
    )
    .bind(session)
    .fetch_all(&mut **transaction)
    .await
    .map_err(database)?;
    sqlx::query("UPDATE SessionInputs SET State='withdrawn' WHERE SessionId=? AND State='pending'")
        .bind(session)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    for id in ids {
        eventTransaction(
            transaction,
            session,
            None,
            None,
            "extension.input.state",
            json!({"inputId":id,"state":"withdrawn"}),
        )
        .await?;
    }
    Ok(())
}

impl StoreJournal {
    pub(super) async fn consumeNextInputs(&self, woke: bool) -> Result<()> {
        let away = self.store.computerAway(&self.sessionId).await?;
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let eligible:i64=sqlx::query_scalar("SELECT COUNT(*) FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.State='running' AND s.State='active' AND json_extract(r.Request,'$.workflow') IS NULL AND NOT EXISTS(SELECT 1 FROM InputQueueBlocks b WHERE b.SessionId=s.Id)")
            .bind(&self.runId).fetch_one(&mut **transaction).await.map_err(database)?;
        if eligible == 0 {
            return Ok(());
        }
        let rows = sqlx::query(
            "SELECT i.*, json_extract(i.Request,'$.priority') AS Priority, ((i.Authority IS r.Authority OR
                (i.Authority IS NULL AND json_extract(r.Authority,'$.kind')='localOwner' AND s.PrincipalId IS NULL))
                AND i.AdmittedAccess IS r.AdmittedAccess) AS SameAuthority
             FROM SessionInputs i JOIN Sessions s ON s.Id=i.SessionId
             JOIN Runs r ON r.Id=? AND r.SessionId=i.SessionId
             WHERE i.SessionId=? AND i.State='pending'
             AND NOT (? AND json_extract(i.Request,'$.whenOnline') IS 1) ORDER BY i.Ordinal",
        )
        .bind(&self.runId)
        .bind(&self.sessionId)
        .bind(away)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        // Keep an earlier input from another credential ahead of later inputs from this Run.
        if rows
            .iter()
            .any(|row| row.get::<&str, _>("Priority") == "now")
        {
            return Ok(());
        }
        let items = rows
            .iter()
            .take_while(|row| row.get::<bool, _>("SameAuthority"))
            .map(inputRow)
            .collect::<Result<Vec<_>>>()?;
        for index in ArmillaryCore::Inputs::selectBatch(&items, true, woke) {
            consumeInputTransaction(
                &mut transaction,
                &self.sessionId,
                &self.runId,
                &items[index],
            )
            .await?;
        }
        crate::Agents::Notifications::consume(
            &mut transaction,
            &self.sessionId,
            "run",
            &self.runId,
            None,
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
/// The fault for an input that arrives while its Session holds a full queue.
pub(crate) fn capacity() -> Fault {
    Fault::new(
        "input.capacity",
        format!(
            "Session already has {} pending inputs",
            crate::Limits::SESSION_PENDING_INPUTS
        ),
    )
}
