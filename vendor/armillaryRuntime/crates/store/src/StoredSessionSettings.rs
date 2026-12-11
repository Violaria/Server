//! A Session's settings: control values, instructions and idle compaction.
//! Each change raises the revision and is announced as `session.settings`;
//! a Run records the settings in force when it is accepted.
use super::*;
use ArmillaryProtocol::{SessionSettings, SessionSettingsUpdate};

/// The settings of a Session that has never changed them.
pub fn InitialSettings() -> SessionSettings {
    SessionSettings {
        Revision: 0,
        Controls: Default::default(),
        Instructions: None,
        InstructionsMode: "Append".into(),
        IdleCompaction: None,
    }
}

pub(crate) async fn SettingsTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<SessionSettings> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM SessionSettings WHERE SessionId=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    match Body {
        Some(Body) => Decode(&Body),
        None => {
            let Created: Option<String> =
                sqlx::query_scalar("SELECT Controls FROM Sessions WHERE Id=?")
                    .bind(Session)
                    .fetch_optional(&mut **Transaction)
                    .await
                    .map_err(Database)?
                    .flatten();
            CreatedSettings(Created)
        }
    }
}

/// Until a Session changes its settings, they hold the controls it was created with.
fn CreatedSettings(Created: Option<String>) -> Result<SessionSettings> {
    let mut Settings = InitialSettings();
    if let Some(Created) = Created {
        Settings.Controls = Decode(&Created)?;
    }
    Ok(Settings)
}

impl Store {
    pub async fn SessionSettings(&self, Session: &str) -> Result<SessionSettings> {
        if !self.SessionExists(Session).await? {
            return Err(Fault::New("Session.NotFound", "Session does not exist"));
        }
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM SessionSettings WHERE SessionId=?")
                .bind(Session)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        match Body {
            Some(Body) => Decode(&Body),
            None => {
                let Created: Option<String> =
                    sqlx::query_scalar("SELECT Controls FROM Sessions WHERE Id=?")
                        .bind(Session)
                        .fetch_optional(&self.Pool)
                        .await
                        .map_err(Database)?
                        .flatten();
                CreatedSettings(Created)
            }
        }
    }
    /// Replaces a Session's settings when `expectedRevision` is current.
    pub async fn PublishSessionSettings(
        &self,
        Session: &str,
        Update: &SessionSettingsUpdate,
    ) -> Result<SessionSettings> {
        ArmillaryProtocol::ValidateDocument("SessionSettingsUpdate", &json!(Update))
            .map_err(|Error| Fault::New("Settings.Invalid", Error))?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let State: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
        match State.as_deref() {
            None => return Err(Fault::New("Session.NotFound", "Session does not exist")),
            Some("Closing" | "Closed") => {
                return Err(Fault::New("Session.NotActive", "Session is closed"));
            }
            Some(_) => {}
        }
        let Current = SettingsTransaction(&mut Transaction, Session).await?;
        if Current.Revision != Update.ExpectedRevision {
            return Err(Fault::New(
                "Settings.Conflict",
                "Session settings changed since they were read",
            )
            .Param("Revision", Current.Revision));
        }
        let Next = SessionSettings {
            Revision: Current.Revision + 1,
            Controls: Update.Controls.clone(),
            Instructions: Update.Instructions.clone(),
            InstructionsMode: Update.InstructionsMode.clone(),
            IdleCompaction: Update.IdleCompaction,
        };
        sqlx::query(
            "INSERT INTO SessionSettings(SessionId,Revision,Body) VALUES(?,?,?) \
             ON CONFLICT(SessionId) DO UPDATE SET Revision=excluded.Revision, Body=excluded.Body",
        )
        .bind(Session)
        .bind(Next.Revision as i64)
        .bind(Encode(&Next)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            None,
            None,
            "Session.Settings",
            json!(Next),
        )
        .await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok(Next)
    }
}
