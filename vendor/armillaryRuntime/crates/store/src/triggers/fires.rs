use super::*;

impl Store {
    pub async fn triggerFireDefinition(
        &self,
        trigger: &str,
        fire: &str,
    ) -> Result<TriggerDefinition> {
        let body:String=sqlx::query_scalar("SELECT d.body FROM triggerFires f JOIN triggerDefinitions d ON d.triggerId=f.triggerId AND d.revision=f.revision WHERE f.id=? AND f.triggerId=?")
            .bind(fire).bind(trigger).fetch_optional(&self.pool).await.map_err(database)?.ok_or_else(missing)?;
        decode(&body)
    }
    pub async fn triggerFire(&self, trigger: &str, fire: &str) -> Result<TriggerFireView> {
        let row = sqlx::query("SELECT * FROM triggerFires WHERE triggerId=? AND id=?")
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
        let mut rows=sqlx::query("SELECT * FROM triggerFires WHERE triggerId=? AND ordinal<? ORDER BY ordinal DESC LIMIT ?")
            .bind(trigger).bind(beforeBound(before)).bind(crate::limits::HISTORY_PAGE as i64 + 1).fetch_all(&self.pool).await.map_err(database)?;
        let more = rows.len() > crate::limits::HISTORY_PAGE;
        rows.truncate(crate::limits::HISTORY_PAGE);
        Ok(TriggerHistory {
            nextCursor: if more {
                rows.last()
                    .map(|rows| rows.get::<i64, _>("ordinal").to_string())
            } else {
                None
            },
            items: rows.iter().map(fireView).collect::<Result<_>>()?,
        })
    }
    /// Pending occurrences in admission order, keyed by fire ID.
    pub async fn pendingTriggerFires(&self) -> Result<Vec<ScanRow<PendingTriggerFire>>> {
        let rows=sqlx::query("SELECT f.*,d.body,d.dependencyDigest,d.publisher FROM triggerFires f JOIN triggerDefinitions d ON d.triggerId=f.triggerId AND d.revision=f.revision WHERE f.state='pending' ORDER BY f.ordinal LIMIT 64").fetch_all(&self.pool).await.map_err(database)?;
        Ok(rows
            .iter()
            .map(|row| ScanRow {
                key: row.get("id"),
                record: (|| {
                    Ok(PendingTriggerFire {
                        publisher: row
                            .get::<Option<&str>, _>("publisher")
                            .map(decode)
                            .transpose()?,
                        view: fireView(row)?,
                        definition: decode(row.get("body"))?,
                        dependencyDigest: row.get("dependencyDigest"),
                        payload: decode(row.get("payload"))?,
                        sessionKey: row.get("sessionKey"),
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
            "SELECT state,sessionId,sessionKey FROM triggerFires WHERE id=? AND triggerId=?",
        )
        .bind(&fire.view.id)
        .bind(&fire.view.triggerId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(missing)?;
        if let Some(session) = row.get::<Option<String>, _>("sessionId") {
            return Ok(session);
        }
        if row.get::<&str, _>("state") != "pending"
            || row.get::<&str, _>("sessionKey") != fire.sessionKey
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
        sqlx::query("INSERT INTO sessions(id,state,workspaceId,snapshot,principalId) VALUES(?,'active',?,?,?)")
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
        sqlx::query("UPDATE triggerFires SET sessionId=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?").bind(key).bind(&fire.view.id).execute(&mut **transaction).await.map_err(database)?;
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
            let owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runs r JOIN triggerFires f ON f.sessionId=r.sessionId WHERE f.id=? AND r.id=? AND r.idemKey=?)").bind(fire).bind(run).bind(fire).fetch_one(&mut **transaction).await.map_err(database)?;
            if !owned {
                return Err(Fault::new(
                    "trigger.ownership",
                    "Run does not belong to this occurrence",
                ));
            }
        }
        sqlx::query("UPDATE triggerFires SET state=?,runId=?,error=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=? AND state='pending'")
            .bind(if run.is_some() {"submitted"} else {"failed"}).bind(run).bind(error.map(|error|encode(&error.errorInfo(fire))).transpose()?).bind(fire).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
