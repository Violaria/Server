use super::*;

impl Store {
    pub async fn triggerFireDefinition(
        &self,
        trigger: &str,
        fire: &str,
    ) -> Result<TriggerDefinition> {
        let body:String=sqlx::query_scalar("SELECT d.Body FROM TriggerFires f JOIN TriggerDefinitions d ON d.TriggerId=f.TriggerId AND d.Revision=f.Revision WHERE f.Id=? AND f.TriggerId=?")
            .bind(fire).bind(trigger).fetch_optional(&self.pool).await.map_err(database)?.ok_or_else(missing)?;
        decode(&body)
    }
    pub async fn triggerFire(&self, trigger: &str, fire: &str) -> Result<TriggerFireView> {
        let row = sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND Id=?")
            .bind(trigger)
            .bind(fire)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(missing)?;
        let mut view = fireView(&row)?;
        if let Some(run) = &view.runId {
            view.run = Some(self.run(run).await?);
        }
        if let Some(session) = &view.sessionId {
            view.jobs = Some(self.jobs(session, None).await?.items);
        }
        Ok(view)
    }
    pub async fn triggerHistory(
        &self,
        trigger: &str,
        before: Option<u64>,
    ) -> Result<TriggerHistory> {
        self.trigger(trigger).await?;
        let mut rows=sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND Ordinal<? ORDER BY Ordinal DESC LIMIT ?")
            .bind(trigger).bind(beforeBound(before)).bind(crate::Limits::HISTORY_PAGE as i64 + 1).fetch_all(&self.pool).await.map_err(database)?;
        let more = rows.len() > crate::Limits::HISTORY_PAGE;
        rows.truncate(crate::Limits::HISTORY_PAGE);
        Ok(TriggerHistory {
            nextCursor: if more {
                rows.last()
                    .map(|rows| rows.get::<i64, _>("Ordinal").to_string())
            } else {
                None
            },
            items: rows.iter().map(fireView).collect::<Result<_>>()?,
        })
    }
    /// Pending occurrences in admission order, keyed by fire ID.
    pub async fn pendingTriggerFires(&self) -> Result<Vec<ScanRow<PendingTriggerFire>>> {
        let rows=sqlx::query("SELECT f.*,d.Body,d.DependencyDigest,d.Publisher FROM TriggerFires f JOIN TriggerDefinitions d ON d.TriggerId=f.TriggerId AND d.Revision=f.Revision WHERE f.State='pending' ORDER BY f.Ordinal LIMIT 64").fetch_all(&self.pool).await.map_err(database)?;
        Ok(rows
            .iter()
            .map(|row| ScanRow {
                key: row.get("Id"),
                record: (|| {
                    Ok(PendingTriggerFire {
                        publisher: row
                            .get::<Option<&str>, _>("Publisher")
                            .map(decode)
                            .transpose()?,
                        view: fireView(row)?,
                        definition: decode(row.get("Body"))?,
                        dependencyDigest: row.get("DependencyDigest"),
                        payload: decode(row.get("Payload"))?,
                        sessionKey: row.get("SessionKey"),
                    })
                })(),
            })
            .collect())
    }
    /// Session and fire linkage are one transaction; retry never creates another owner.
    pub async fn createTriggerSession(
        &self,
        fire: &PendingTriggerFire,
        snapshot: &SessionSnapshot,
    ) -> Result<String> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query(
            "SELECT State,SessionId,SessionKey FROM TriggerFires WHERE Id=? AND TriggerId=?",
        )
        .bind(&fire.view.id)
        .bind(&fire.view.triggerId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(missing)?;
        if let Some(session) = row.get::<Option<String>, _>("SessionId") {
            return Ok(session);
        }
        if row.get::<&str, _>("State") != "pending"
            || row.get::<&str, _>("SessionKey") != fire.sessionKey
        {
            return Err(conflict());
        }
        let publisher = fire.publisher.as_ref().ok_or_else(|| {
            Fault::new(
                "trigger.invalid",
                "Republish this trigger to bind its execution authority",
            )
        })?;
        let key = &fire.sessionKey;
        sqlx::query("INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot,PrincipalId) VALUES(?,'active',?,?,?)")
            .bind(key)
            .bind(&fire.definition.workspaceId)
            .bind(encode(snapshot)?)
            .bind(publisher.principalId())
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        eventTransaction(
            &mut transaction,
            key,
            None,
            None,
            "session.state",
            json!({"state":"active"}),
        )
        .await?;
        eventTransaction(&mut transaction,key,None,None,"extension.trigger.origin",json!({"triggerId":fire.view.triggerId,"revision":fire.view.revision,"fireId":fire.view.id})).await?;
        sqlx::query("UPDATE TriggerFires SET SessionId=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?").bind(key).bind(&fire.view.id).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(key.clone())
    }
    pub async fn finishTriggerFire(
        &self,
        fire: &str,
        run: Option<&str>,
        error: Option<&Fault>,
    ) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        if let Some(run) = run {
            let owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs r JOIN TriggerFires f ON f.SessionId=r.SessionId WHERE f.Id=? AND r.Id=? AND r.IdemKey=?)").bind(fire).bind(run).bind(fire).fetch_one(&mut **transaction).await.map_err(database)?;
            if !owned {
                return Err(Fault::new(
                    "trigger.ownership",
                    "Run does not belong to this occurrence",
                ));
            }
        }
        sqlx::query("UPDATE TriggerFires SET State=?,RunId=?,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND State='pending'")
            .bind(if run.is_some() {"submitted"} else {"failed"}).bind(run).bind(error.map(|error|encode(&error.errorInfo(fire))).transpose()?).bind(fire).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
