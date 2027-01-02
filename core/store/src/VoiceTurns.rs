//! Voice turns in the Session transcript. A turn a provider realtime model
//! answered is recorded as a Run that has already ended, with the provider's
//! transcripts as its messages; a reply the user cut short is marked on its Run.
use super::*;

/// One finished provider turn.
pub struct VoiceExchange<'a> {
    pub Key: &'a str,
    pub User: &'a str,
    pub Assistant: &'a str,
    /// Recorded with the Run as its `Extension.Voice.Exchange` event.
    pub Detail: Value,
}

impl Store {
    /// Records a provider voice turn as a completed Run of the Session and
    /// returns its ID; a repeated key returns the Run it recorded before.
    pub async fn RecordVoiceExchange(
        &self,
        Session: &str,
        Exchange: VoiceExchange<'_>,
    ) -> Result<String> {
        crate::RequireIdempotencyKey(Exchange.Key)?;
        let Request = RunRequest {
            TimeZone: None,
            Input: Exchange.User.to_owned(),
            AttemptOf: None,
            Driven: None,
            Workflow: None,
            Skill: None,
            Compaction: None,
            Controls: None,
            Attachments: None,
            CompactionWindow: None,
        };
        let Body = Encode(&Request)?;
        let Hash = Digest(Body.as_bytes());
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Recorded: Option<String> =
            sqlx::query_scalar("SELECT Id FROM Runs WHERE SessionId=? AND IdemKey=?")
                .bind(Session)
                .bind(Exchange.Key)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if let Some(Run) = Recorded {
            return Ok(Run);
        }
        let Row = sqlx::query("SELECT State,Snapshot FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        if Row.get::<String, _>("State") != "Active" {
            return Err(Fault::New("Session.NotActive", "Session is not active"));
        }
        // A Run at work owns the end of the conversation until it is over.
        let Working: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs WHERE SessionId=? AND State IN ('Queued','Running','AwaitingPermission'))")
            .bind(Session)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Working {
            return Err(Fault::New(
                "Run.Active",
                "Session already has an active Run",
            ));
        }
        let Run = Id();
        let Settings =
            crate::StoredSessionSettings::SettingsTransaction(&mut Transaction, Session).await?;
        sqlx::query("INSERT INTO Runs(Id,SessionId,State,Request,Settings,Snapshot,IdemKey,RequestHash) VALUES(?,?,'Completed',?,?,?,?,?)")
            .bind(&Run)
            .bind(Session)
            .bind(&Body)
            .bind(Encode(&Settings)?)
            .bind(Row.get::<String, _>("Snapshot"))
            .bind(Exchange.Key)
            .bind(Hash)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            Some(&Run),
            None,
            "Run.Accepted",
            json!({"RunId":Run,"State":"Queued","AttemptOf":null,"Actor":null}),
        )
        .await?;
        for (Role, Text) in [("User", Exchange.User), ("Assistant", Exchange.Assistant)] {
            if !Text.is_empty() {
                MessageTransaction(&mut Transaction, Session, &Run, &TextMessage(Role, Text))
                    .await?;
            }
        }
        EventTransaction(
            &mut Transaction,
            Session,
            Some(&Run),
            None,
            "Extension.Voice.Exchange",
            Exchange.Detail,
        )
        .await?;
        EventTransaction(
            &mut Transaction,
            Session,
            Some(&Run),
            None,
            "Run.State",
            json!({"RunId":Run,"State":"Completed"}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Run)
    }

    /// Marks where the user cut a Run's spoken reply short.
    pub async fn RecordVoiceInterruption(
        &self,
        Session: &str,
        Run: &str,
        Payload: Value,
    ) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Owned: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs WHERE Id=? AND SessionId=?)")
                .bind(Run)
                .bind(Session)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        if !Owned {
            return Err(Fault::New("Run.NotFound", "Run does not exist"));
        }
        EventTransaction(
            &mut Transaction,
            Session,
            Some(Run),
            None,
            "Extension.Voice.Interrupted",
            Payload,
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
