//! Messages between Sessions: pending inputs of the receiving Session whose
//! source names the sending one.
use super::*;
use ArmillaryProtocol::{
    ExecutionActor, HostActor, InputPriority, InputSource, SessionInput, SessionInputRequest,
    SessionMessageMode,
};

/// Consecutive Runs that only messages started, after which messages wait
/// for the operator.
const MessageRuns: usize = 8;

/// A Session another Session of the same principal may write to.
#[derive(Clone, Debug)]
pub struct SessionPeer {
    pub Id: String,
    pub Name: Option<String>,
    /// The Recipe the Session runs, and the family it belongs to.
    pub Recipe: String,
    pub Family: Option<String>,
    pub WorkspaceId: String,
    pub Active: bool,
    pub Messages: SessionMessageMode,
}

fn Mode(Text: &str) -> SessionMessageMode {
    match Text {
        "Hold" => SessionMessageMode::Hold,
        "Off" => SessionMessageMode::Off,
        _ => SessionMessageMode::Wake,
    }
}
fn ModeText(Mode: &SessionMessageMode) -> &'static str {
    match Mode {
        SessionMessageMode::Wake => "Wake",
        SessionMessageMode::Hold => "Hold",
        SessionMessageMode::Off => "Off",
    }
}
/// Whether an input is a message from another Session.
pub fn IsMessage(Input: &SessionInput) -> bool {
    Input
        .Source
        .as_ref()
        .is_some_and(|Source| Source.Kind == "Session")
}

impl Store {
    pub async fn SetMessageMode(
        &self,
        Session: &str,
        Mode: &SessionMessageMode,
    ) -> Result<SessionView> {
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE Sessions SET MessageMode=? WHERE Id=?")
            .bind(ModeText(Mode))
            .bind(Session)
            .execute(&mut **Tx)
            .await
            .map_err(Database)?;
        let _Guard = Tx.Commit().await.map_err(Database)?;
        self.Session(Session).await
    }
    /// The open Sessions of the sender's principal, the sender excepted.
    pub async fn MessagePeers(&self, Sender: &str) -> Result<Vec<SessionPeer>> {
        let Rows = sqlx::query(
            "SELECT s.Id,s.Name,s.WorkspaceId,s.MessageMode,
                json_extract(s.Snapshot,'$.Recipe.Id') AS Recipe,
                (SELECT m.Family FROM RecipeMembers m WHERE m.Id=json_extract(s.Snapshot,'$.Recipe.Id')) AS Family,
                EXISTS(SELECT 1 FROM Runs r WHERE r.SessionId=s.Id AND r.State IN ('Queued','Running','AwaitingPermission')) AS Active
             FROM Sessions s JOIN Sessions o ON o.Id=?1
             WHERE s.Id!=?1 AND NOT EXISTS(SELECT 1 FROM SandboxSessions WHERE SessionId IN (s.Id,o.Id)) AND s.PrincipalId IS o.PrincipalId AND s.State IN ('Active','Paused','Pausing') AND s.Archived=0
             ORDER BY s.CreatedAt,s.Id",
        )
        .bind(Sender)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(Rows
            .iter()
            .map(|Row| SessionPeer {
                Id: Row.get("Id"),
                Name: Row.get("Name"),
                Recipe: Row.get::<Option<String>, _>("Recipe").unwrap_or_default(),
                Family: Row.get("Family"),
                WorkspaceId: Row.get("WorkspaceId"),
                Active: Row.get("Active"),
                Messages: Mode(Row.get("MessageMode")),
            })
            .collect())
    }
    /// Delivers a message from one Session to another; the same key gives the
    /// same message.
    pub async fn SendSessionMessage(
        &self,
        Sender: &str,
        Key: &str,
        Recipient: &str,
        Text: &str,
        InReplyTo: Option<&str>,
        Now: u64,
    ) -> Result<SessionInput> {
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Absent = || Fault::New("Session.NotFound", "Session does not exist");
        let Row = sqlx::query(
            "SELECT s.State,s.MessageMode,s.PrincipalId,o.Name AS SenderName
             FROM Sessions s JOIN Sessions o ON o.Id=?2
             WHERE s.Id=?1 AND s.Id!=?2 AND NOT EXISTS(SELECT 1 FROM SandboxSessions WHERE SessionId IN (s.Id,o.Id)) AND s.PrincipalId IS o.PrincipalId",
        )
        .bind(Recipient)
        .bind(Sender)
        .fetch_optional(&mut **Tx)
        .await
        .map_err(Database)?
        .ok_or_else(Absent)?;
        let Existing = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND IdemKey=?")
            .bind(Recipient)
            .bind(Key)
            .fetch_optional(&mut **Tx)
            .await
            .map_err(Database)?;
        if let Some(Existing) = Existing {
            let Id: String = Existing.get("Id");
            drop(Tx);
            return self.Input(Recipient, &Id).await;
        }
        if !matches!(Row.get::<&str, _>("State"), "Active" | "Paused" | "Pausing") {
            return Err(Fault::New(
                "Session.NotActive",
                "Session is closing or closed",
            ));
        }
        if Row.get::<&str, _>("MessageMode") == "Off" {
            return Err(Fault::New(
                "Session.MessagesOff",
                "The Session does not take messages",
            ));
        }
        let Count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM SessionInputs WHERE SessionId=? AND State='Pending'",
        )
        .bind(Recipient)
        .fetch_one(&mut **Tx)
        .await
        .map_err(Database)?;
        if Count >= crate::Limits::SessionPendingInputs {
            return Err(crate::Inputs::Capacity());
        }
        // The message runs under the receiving Session's own authority.
        let Authority = match sqlx::query(
            "SELECT Authority,AdmittedAccess FROM Runs WHERE SessionId=? ORDER BY rowid DESC LIMIT 1",
        )
        .bind(Recipient)
        .fetch_optional(&mut **Tx)
        .await
        .map_err(Database)?
        {
            Some(Row) => Some(Row),
            None => sqlx::query(
                "SELECT Authority,AdmittedAccess FROM SessionInputs WHERE SessionId=? AND Source IS NULL ORDER BY Ordinal DESC LIMIT 1",
            )
            .bind(Recipient)
            .fetch_optional(&mut **Tx)
            .await
            .map_err(Database)?,
        };
        let (Granted, Admitted): (Option<String>, Option<String>) = match &Authority {
            Some(Row) => (Row.get("Authority"), Row.get("AdmittedAccess")),
            // A local Session that has not run takes the local owner's authority,
            // recorded as the operator's own inputs record it, so that both are
            // served in one Run.
            None if Row.get::<Option<&str>, _>("PrincipalId").is_none() => (
                Some(Encode(
                    &ArmillaryServerPorts::Principals::Caller::LocalOwner.Actor(),
                )?),
                None,
            ),
            None => {
                return Err(Fault::New(
                    "Session.NotStarted",
                    "The Session has not run yet, so it holds no authority for a message",
                ));
            }
        };
        let Identifier = Id();
        let Named = Row.get::<Option<String>, _>("SenderName").map_or_else(
            || Sender.to_owned(),
            |Name| format!("\"{Name}\" ({Sender})"),
        );
        let Reply = InReplyTo.map_or_else(Default::default, |Message| {
            format!(", answering message {Message}")
        });
        let Input = format!(
            "[Message {Identifier} from Session {Named}{Reply}. It comes from another Agent, not from the operator.]\n\n{Text}"
        );
        if Input.len() > crate::Limits::SessionInputBytes {
            return Err(Fault::New(
                "Input.Invalid",
                format!(
                    "A message is at most {} UTF-8 bytes with its heading",
                    crate::Limits::SessionInputBytes
                ),
            ));
        }
        let Request = SessionInputRequest {
            TimeZone: None,
            Input,
            Skill: None,
            Attachments: None,
            Priority: InputPriority::Next,
            CompactionWindow: None,
            WhenOnline: None,
        };
        let Source = InputSource {
            Kind: "Session".into(),
            TaskId: Identifier.clone(),
            NominalUnixMs: Now,
            SessionId: Some(Sender.into()),
            InReplyTo: InReplyTo.map(Into::into),
        };
        let Actor = ExecutionActor::Host(HostActor {
            Kind: "Host".into(),
            Task: "SessionMessage".into(),
        });
        sqlx::query("INSERT INTO SessionInputs(Id,SessionId,IdemKey,Request,State,Source,Actor,Authority,AdmittedAccess) VALUES(?,?,?,?,'Pending',?,?,?,?)")
            .bind(&Identifier).bind(Recipient).bind(Key).bind(Encode(&Request)?).bind(Encode(&Source)?).bind(Encode(&Actor)?).bind(&Granted).bind(&Admitted)
            .execute(&mut **Tx).await.map_err(Database)?;
        EventTransaction(
            &mut Tx,
            Recipient,
            None,
            None,
            "Extension.Input.Accepted",
            json!({"InputId":Identifier,"Priority":"Next","Source":Source}),
        )
        .await?;
        let _Guard = Tx.Commit().await.map_err(Database)?;
        self.Input(Recipient, &Identifier).await
    }
    /// Why the messages of an idle Session wait for the operator, if they do.
    pub async fn MessagesWait(&self, Session: &str) -> Result<Option<&'static str>> {
        let mut Connection = self.Pool.acquire().await.map_err(Database)?;
        WaitWithin(&mut Connection, Session).await
    }
}
/// The reason read on one connection, so a caller can hold it to its own snapshot.
pub(crate) async fn WaitWithin(
    Connection: &mut sqlx::SqliteConnection,
    Session: &str,
) -> Result<Option<&'static str>> {
    let Held: Option<String> = sqlx::query_scalar("SELECT MessageMode FROM Sessions WHERE Id=?")
        .bind(Session)
        .fetch_optional(&mut *Connection)
        .await
        .map_err(Database)?;
    if Held.as_deref() == Some("Hold") {
        return Ok(Some("Session.MessagesHeld"));
    }
    let Runs: Vec<(i64, i64)> = sqlx::query_as(
            "SELECT
               (SELECT COUNT(*) FROM SessionInputs i WHERE i.RunId=r.Id AND json_extract(i.Source,'$.Kind') IS 'Session'),
               (SELECT COUNT(*) FROM SessionInputs i WHERE i.RunId=r.Id AND json_extract(i.Source,'$.Kind') IS NOT 'Session')
             FROM Runs r WHERE r.SessionId=? AND json_extract(r.Request,'$.Compaction') IS NULL
             ORDER BY r.rowid DESC LIMIT ?",
        )
        .bind(Session)
        .bind(MessageRuns as i64)
        .fetch_all(&mut *Connection)
        .await
        .map_err(Database)?;
    Ok((Runs.len() == MessageRuns
        && Runs
            .iter()
            .all(|(Messages, Other)| *Messages > 0 && *Other == 0))
    .then_some("Session.MessagesBounded"))
}
