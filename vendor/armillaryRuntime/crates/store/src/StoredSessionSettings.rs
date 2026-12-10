//! A Session's settings: control values, instructions and idle compaction.
//! Each change raises the revision and is announced as `session.settings`;
//! a Run records the settings in force when it is accepted.
use super::*;
use ArmillaryProtocol::{SessionSettings, SessionSettingsUpdate};

/// The settings of a Session that has never changed them.
pub fn initialSettings() -> SessionSettings {
    SessionSettings {
        revision: 0,
        controls: Default::default(),
        instructions: None,
        instructionsMode: "append".into(),
        idleCompaction: None,
    }
}

pub(crate) async fn settingsTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<SessionSettings> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM SessionSettings WHERE SessionId=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    match body {
        Some(body) => decode(&body),
        None => {
            let created: Option<String> =
                sqlx::query_scalar("SELECT Controls FROM Sessions WHERE Id=?")
                    .bind(session)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(database)?
                    .flatten();
            createdSettings(created)
        }
    }
}

/// Until a Session changes its settings, they hold the controls it was created with.
fn createdSettings(created: Option<String>) -> Result<SessionSettings> {
    let mut settings = initialSettings();
    if let Some(created) = created {
        settings.controls = decode(&created)?;
    }
    Ok(settings)
}

impl Store {
    pub async fn sessionSettings(&self, session: &str) -> Result<SessionSettings> {
        if !self.sessionExists(session).await? {
            return Err(Fault::new("session.notFound", "Session does not exist"));
        }
        let body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM SessionSettings WHERE SessionId=?")
                .bind(session)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        match body {
            Some(body) => decode(&body),
            None => {
                let created: Option<String> =
                    sqlx::query_scalar("SELECT Controls FROM Sessions WHERE Id=?")
                        .bind(session)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(database)?
                        .flatten();
                createdSettings(created)
            }
        }
    }
    /// Replaces a Session's settings when `expectedRevision` is current.
    pub async fn publishSessionSettings(
        &self,
        session: &str,
        update: &SessionSettingsUpdate,
    ) -> Result<SessionSettings> {
        ArmillaryProtocol::ValidateDocument("SessionSettingsUpdate", &json!(update))
            .map_err(|error| Fault::new("settings.invalid", error))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let state: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        match state.as_deref() {
            None => return Err(Fault::new("session.notFound", "Session does not exist")),
            Some("closing" | "closed") => {
                return Err(Fault::new("session.notActive", "Session is closed"));
            }
            Some(_) => {}
        }
        let current = settingsTransaction(&mut transaction, session).await?;
        if current.revision != update.expectedRevision {
            return Err(Fault::new(
                "settings.conflict",
                "Session settings changed since they were read",
            )
            .param("revision", current.revision));
        }
        let next = SessionSettings {
            revision: current.revision + 1,
            controls: update.controls.clone(),
            instructions: update.instructions.clone(),
            instructionsMode: update.instructionsMode.clone(),
            idleCompaction: update.idleCompaction,
        };
        sqlx::query(
            "INSERT INTO SessionSettings(SessionId,Revision,Body) VALUES(?,?,?) \
             ON CONFLICT(SessionId) DO UPDATE SET Revision=excluded.Revision, Body=excluded.Body",
        )
        .bind(session)
        .bind(next.revision as i64)
        .bind(encode(&next)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "session.settings",
            json!(next),
        )
        .await?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(next)
    }
}
