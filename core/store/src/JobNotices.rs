//! A Job's terminal state, recorded with that state and delivered once to the
//! Run or Agent execution that started the Job. A notice whose owner has ended
//! goes to the Session's next Run.
use super::*;

/// Bytes of a Job's result a notice repeats.
const SummaryBytes: usize = 512;
/// Notices one delivery adds to a conversation.
const Delivered: i64 = 16;

/// Who receives pending notices.
pub(crate) enum Recipient<'a> {
    /// A Run: its own notices, and those whose owner has ended.
    Run(&'a str),
    /// An Agent execution: its own notices.
    Agent { Agent: &'a str, Execution: &'a str },
}

fn Terminal(State: &JobState) -> bool {
    matches!(
        State,
        JobState::Completed | JobState::Failed | JobState::Cancelled | JobState::Interrupted
    )
}

/// What a Job ended with, in a few hundred bytes: its error, or the start of
/// its result and the number of artifacts it made.
fn Summary(Job: &JobView) -> String {
    if let Some(Error) = &Job.Error {
        return format!("{}: {}", Error.Code, Error.Message);
    }
    let Some(Outcome) = &Job.Outcome else {
        return Job
            .Note
            .as_ref()
            .map_or_else(Default::default, Clone::clone);
    };
    let mut Text = ArmillaryServerPorts::StableJson::ToString(&Outcome.Content).expect("JSON");
    if Text.len() > SummaryBytes {
        let mut End = SummaryBytes;
        while !Text.is_char_boundary(End) {
            End -= 1;
        }
        Text.truncate(End);
        Text.push('…');
    }
    if !Outcome.Artifacts.is_empty() {
        Text = format!("{Text} ({} artifacts)", Outcome.Artifacts.len());
    }
    Text
}

/// Records the notice of `job` when it has reached a terminal state, in the
/// transaction that records the state. A Job that reaches a terminal state
/// again, after a resume, gets a new notice; the same state is noticed once.
pub(crate) async fn Record(Transaction: &mut Transaction<'_, Sqlite>, Job: &JobView) -> Result<()> {
    if !Terminal(&Job.Summary.State) {
        return Ok(());
    }
    // A workflow Run has no conversation to receive the notice.
    let Conversational: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM Runs WHERE Id=? AND json_extract(Request,'$.Workflow') IS NULL)",
    )
    .bind(&Job.Summary.RunId)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if !Conversational {
        return Ok(());
    }
    let Body = json!({"NotificationId":format!("jobResult:{}", Job.Summary.Id),"JobId":Job.Summary.Id,"Kind":Job.Summary.Kind,"State":Job.Summary.State,"Summary":Summary(Job)});
    sqlx::query("INSERT INTO JobNotifications(JobId,SessionId,OwnerKind,OwnerId,Body) VALUES(?,?,'Run',?,?) ON CONFLICT(JobId) DO UPDATE SET Body=excluded.Body,Consumed=0 WHERE JobNotifications.Body IS NOT excluded.Body")
        .bind(&Job.Summary.Id)
        .bind(&Job.Summary.SessionId)
        .bind(&Job.Summary.RunId)
        .bind(Encode(&Body)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}

/// The notices of `session` that `recipient` receives now. A Run receives its
/// own and those of Runs and Agent executions that have ended.
const Pending: &str = "SELECT n.JobId,n.Body,(SELECT CAST(round((julianday(j.UpdatedAt)-2440587.5)*86400000) AS INTEGER) FROM Jobs j WHERE j.Id=n.JobId) AS SettledAt FROM JobNotifications n WHERE n.SessionId=?1 AND n.Consumed=0 AND (
    (?2 IS NOT NULL AND n.OwnerKind='Run' AND (n.OwnerId=?2 OR NOT EXISTS(SELECT 1 FROM Runs r WHERE r.Id=n.OwnerId AND r.State IN ('Queued','Running','AwaitingPermission'))))
    OR (?2 IS NOT NULL AND n.OwnerKind='Agent' AND NOT EXISTS(SELECT 1 FROM AgentExecutions e WHERE e.Id=n.OwnerId AND e.State IN ('Queued','Running','WaitingApproval','Paused')))
    OR (?3 IS NOT NULL AND n.OwnerKind='Agent' AND n.OwnerId=?3))
  ORDER BY n.rowid LIMIT ?4";

fn Owners<'a>(Recipient: &Recipient<'a>) -> (Option<&'a str>, Option<&'a str>) {
    match *Recipient {
        Recipient::Run(Run) => (Some(Run), None),
        Recipient::Agent { Execution, .. } => (None, Some(Execution)),
    }
}

/// Adds the pending notices of `recipient` to its conversation, one user
/// message per Job, and marks them delivered.
pub(crate) async fn Deliver(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Recipient: Recipient<'_>,
    Limit: u64,
) -> Result<usize> {
    let (Run, Execution) = Owners(&Recipient);
    let Rows = sqlx::query(Pending)
        .bind(Session)
        .bind(Run)
        .bind(Execution)
        .bind(Delivered)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
    for Row in &Rows {
        let Job: String = Row.get("JobId");
        let Base = format!("jobResult:{Job}");
        // A Job noticed again after a resume keeps its earlier message.
        let Earlier: i64 = match &Recipient {
            Recipient::Run(_) => sqlx::query_scalar(
                "SELECT COUNT(*) FROM Messages WHERE Id=?1 OR substr(Id,1,length(?1)+1)=?1||':'",
            )
            .bind(&Base)
            .fetch_one(&mut **Transaction)
            .await,
            Recipient::Agent { Agent, .. } => sqlx::query_scalar(
                "SELECT COUNT(*) FROM AgentMessages WHERE AgentId=?2 AND (Id=?1 OR substr(Id,1,length(?1)+1)=?1||':')",
            )
            .bind(&Base)
            .bind(Agent)
            .fetch_one(&mut **Transaction)
            .await,
        }
        .map_err(Database)?;
        let mut Message = TextMessage("User", Row.get::<String, _>("Body"));
        // The mark a client shows the notice by: the Job and when it settled.
        Message.Source = Some(InputSource {
            Kind: "JobNotice".into(),
            TaskId: Job.clone(),
            NominalUnixMs: Row.get::<Option<i64>, _>("SettledAt").unwrap_or(0).max(0) as u64,
            SessionId: None,
            InReplyTo: None,
        });
        Message.Id = if Earlier == 0 {
            Base
        } else {
            format!("{Base}:{Earlier}")
        };
        match &Recipient {
            Recipient::Run(Run) => MessageTransaction(Transaction, Session, Run, &Message).await?,
            Recipient::Agent { Agent, Execution } => {
                crate::Agents::AppendMessage(Transaction, Agent, Execution, &Message, Limit).await?
            }
        }
        sqlx::query("UPDATE JobNotifications SET Consumed=1 WHERE JobId=?")
            .bind(&Job)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
    }
    Ok(Rows.len())
}

impl Store {
    /// The Jobs whose notices Run `run` of `session` would receive now.
    pub async fn PendingJobNotices(&self, Session: &str, Run: &str) -> Result<Vec<String>> {
        let Rows = sqlx::query(Pending)
            .bind(Session)
            .bind(Run)
            .bind(Option::<&str>::None)
            .bind(Delivered)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(Rows.iter().map(|Row| Row.get("JobId")).collect())
    }
}
