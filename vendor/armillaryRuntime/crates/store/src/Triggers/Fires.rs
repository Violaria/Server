use super::*;

impl Store {
    pub async fn TriggerFireDefinition(
        &self,
        Trigger: &str,
        Fire: &str,
    ) -> Result<TriggerDefinition> {
        let Body:String=sqlx::query_scalar("SELECT d.Body FROM TriggerFires f JOIN TriggerDefinitions d ON d.TriggerId=f.TriggerId AND d.Revision=f.Revision WHERE f.Id=? AND f.TriggerId=?")
            .bind(Fire).bind(Trigger).fetch_optional(&self.Pool).await.map_err(Database)?.ok_or_else(Missing)?;
        Decode(&Body)
    }
    pub async fn TriggerFire(&self, Trigger: &str, Fire: &str) -> Result<TriggerFireView> {
        let Row = sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND Id=?")
            .bind(Trigger)
            .bind(Fire)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(Missing)?;
        let mut View = FireView(&Row)?;
        if let Some(Run) = &View.RunId {
            View.Run = Some(self.Run(Run).await?);
        }
        if let Some(Session) = &View.SessionId {
            View.Jobs = Some(self.Jobs(Session, None).await?.Items);
        }
        Ok(View)
    }
    pub async fn TriggerHistory(
        &self,
        Trigger: &str,
        Before: Option<u64>,
    ) -> Result<TriggerHistory> {
        self.Trigger(Trigger).await?;
        let mut Rows=sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND Ordinal<? ORDER BY Ordinal DESC LIMIT ?")
            .bind(Trigger).bind(BeforeBound(Before)).bind(crate::Limits::HistoryPage as i64 + 1).fetch_all(&self.Pool).await.map_err(Database)?;
        let More = Rows.len() > crate::Limits::HistoryPage;
        Rows.truncate(crate::Limits::HistoryPage);
        Ok(TriggerHistory {
            NextCursor: if More {
                Rows.last()
                    .map(|Rows| Rows.get::<i64, _>("Ordinal").to_string())
            } else {
                None
            },
            Items: Rows.iter().map(FireView).collect::<Result<_>>()?,
        })
    }
    /// Pending occurrences in admission order, keyed by fire ID.
    pub async fn PendingTriggerFires(&self) -> Result<Vec<ScanRow<PendingTriggerFire>>> {
        let Rows=sqlx::query("SELECT f.*,d.Body,d.DependencyDigest,d.Publisher FROM TriggerFires f JOIN TriggerDefinitions d ON d.TriggerId=f.TriggerId AND d.Revision=f.Revision WHERE f.State='Pending' ORDER BY f.Ordinal LIMIT 64").fetch_all(&self.Pool).await.map_err(Database)?;
        Ok(Rows
            .iter()
            .map(|Row| ScanRow {
                Key: Row.get("Id"),
                Record: (|| {
                    Ok(PendingTriggerFire {
                        Publisher: Row
                            .get::<Option<&str>, _>("Publisher")
                            .map(Decode)
                            .transpose()?,
                        View: FireView(Row)?,
                        Definition: Decode(Row.get("Body"))?,
                        DependencyDigest: Row.get("DependencyDigest"),
                        Payload: Decode(Row.get("Payload"))?,
                        SessionKey: Row.get("SessionKey"),
                    })
                })(),
            })
            .collect())
    }
    /// Session and fire linkage are one transaction; retry never creates another owner.
    pub async fn CreateTriggerSession(
        &self,
        Fire: &PendingTriggerFire,
        Snapshot: &SessionSnapshot,
    ) -> Result<String> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query(
            "SELECT State,SessionId,SessionKey FROM TriggerFires WHERE Id=? AND TriggerId=?",
        )
        .bind(&Fire.View.Id)
        .bind(&Fire.View.TriggerId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(Missing)?;
        if let Some(Session) = Row.get::<Option<String>, _>("SessionId") {
            return Ok(Session);
        }
        if Row.get::<&str, _>("State") != "Pending"
            || Row.get::<&str, _>("SessionKey") != Fire.SessionKey
        {
            return Err(Conflict());
        }
        let Publisher = Fire.Publisher.as_ref().ok_or_else(|| {
            Fault::New(
                "Trigger.Invalid",
                "Republish this trigger to bind its execution authority",
            )
        })?;
        let Key = &Fire.SessionKey;
        sqlx::query("INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot,PrincipalId) VALUES(?,'Active',?,?,?)")
            .bind(Key)
            .bind(&Fire.Definition.WorkspaceId)
            .bind(Encode(Snapshot)?)
            .bind(Publisher.PrincipalId())
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Key,
            None,
            None,
            "Session.State",
            json!({"State":"Active"}),
        )
        .await?;
        EventTransaction(&mut Transaction,Key,None,None,"Extension.Trigger.Origin",json!({"TriggerId":Fire.View.TriggerId,"Revision":Fire.View.Revision,"FireId":Fire.View.Id})).await?;
        sqlx::query("UPDATE TriggerFires SET SessionId=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?").bind(Key).bind(&Fire.View.Id).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Key.clone())
    }
    pub async fn FinishTriggerFire(
        &self,
        Fire: &str,
        Run: Option<&str>,
        Error: Option<&Fault>,
    ) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        if let Some(Run) = Run {
            let Owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs r JOIN TriggerFires f ON f.SessionId=r.SessionId WHERE f.Id=? AND r.Id=? AND r.IdemKey=?)").bind(Fire).bind(Run).bind(Fire).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if !Owned {
                return Err(Fault::New(
                    "Trigger.Ownership",
                    "Run does not belong to this occurrence",
                ));
            }
        }
        sqlx::query("UPDATE TriggerFires SET State=?,RunId=?,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND State='Pending'")
            .bind(if Run.is_some() {"Submitted"} else {"Failed"}).bind(Run).bind(Error.map(|Error|Encode(&Error.ErrorInfo(Fire))).transpose()?).bind(Fire).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
