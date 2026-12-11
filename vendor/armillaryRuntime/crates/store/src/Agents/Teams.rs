use super::*;

/// A member of a team and the state of its latest execution.
#[derive(Clone, Debug, serde::Serialize)]
pub struct TeamMember {
    pub AgentId: String,
    pub Name: Option<String>,
    pub State: Option<String>,
}

fn TeamNotFound(Team: &str) -> Fault {
    Fault::New("Agent.TeamNotFound", "The Session has no such team").Param("Team", Team)
}

/// Refuses a team the Session does not have or has ended.
pub(super) async fn RequireTeam(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Team: &str,
) -> Result<()> {
    let Ended: Option<bool> =
        sqlx::query_scalar("SELECT Ended FROM AgentTeams WHERE SessionId=? AND Name=?")
            .bind(Session)
            .bind(Team)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    match Ended {
        None => Err(TeamNotFound(Team)),
        Some(true) => Err(Fault::New("Agent.TeamState", "The team has ended").Param("Team", Team)),
        Some(false) => Ok(()),
    }
}

impl Store {
    /// Makes a team. A repeated request with its key answers as the first did.
    pub async fn CreateTeam(
        &self,
        Session: &str,
        KeyValue: &str,
        Team: &str,
        Description: Option<&str>,
    ) -> Result<()> {
        Key(KeyValue)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Root = SessionTransaction(&mut Transaction, Session, true).await?;
        let Policy = Agents::Policy(&Root)?;
        let Taken: Option<String> =
            sqlx::query_scalar("SELECT IdemKey FROM AgentTeams WHERE SessionId=? AND Name=?")
                .bind(Session)
                .bind(Team)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if let Some(Previous) = Taken {
            return if Previous == KeyValue {
                Ok(())
            } else {
                Err(Fault::New(
                    "Agent.NameConflict",
                    "The Session has or had a team of this name",
                ))
            };
        }
        let Count: i64 = sqlx::query_scalar("SELECT count(*) FROM AgentTeams WHERE SessionId=?")
            .bind(Session)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Count >= Policy.MaxAgents as i64 {
            return Err(Fault::New(
                "Agent.Capacity",
                "Session Agent capacity is exhausted",
            ));
        }
        sqlx::query(
            "INSERT INTO AgentTeams(SessionId,Name,Description,IdemKey,CreatedAt) VALUES(?,?,?,?,?)",
        )
        .bind(Session)
        .bind(Team)
        .bind(Description)
        .bind(KeyValue)
        .bind(Now())
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Notice(
            &mut Transaction,
            Session,
            "Team",
            json!({"Team":Team,"State":"Active"}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// The members of a team, ended or not.
    pub async fn TeamMembers(&self, Session: &str, Team: &str) -> Result<Vec<TeamMember>> {
        let Known: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM AgentTeams WHERE SessionId=? AND Name=?)",
        )
        .bind(Session)
        .bind(Team)
        .fetch_one(&self.Pool)
        .await
        .map_err(Database)?;
        if !Known {
            return Err(TeamNotFound(Team));
        }
        Ok(sqlx::query(
            "SELECT a.Id,a.Name,(SELECT e.State FROM AgentExecutions e WHERE e.AgentId=a.Id ORDER BY e.Ordinal DESC LIMIT 1) AS State
              FROM Agents a WHERE a.SessionId=? AND json_extract(a.Body,'$.Team')=? ORDER BY a.rowid",
        )
        .bind(Session)
        .bind(Team)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        .iter()
        .map(|Row| TeamMember {
            AgentId: Row.get("Id"),
            Name: Row.get("Name"),
            State: Row.get("State"),
        })
        .collect())
    }
    /// Refuses a team the Session does not have or has ended.
    pub async fn RequireTeam(&self, Session: &str, Team: &str) -> Result<()> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        RequireTeam(&mut Transaction, Session, Team).await
    }
    /// Ends a team; ending it again changes nothing.
    pub async fn EndTeam(&self, Session: &str, Team: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Ended = sqlx::query("UPDATE AgentTeams SET Ended=1 WHERE SessionId=? AND Name=?")
            .bind(Session)
            .bind(Team)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected();
        if Ended == 0 {
            return Err(TeamNotFound(Team));
        }
        Notice(
            &mut Transaction,
            Session,
            "Team",
            json!({"Team":Team,"State":"Ended"}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// The Agent of the Session with this ID, or else this name.
    pub async fn AgentNamed(&self, Session: &str, Agent: &str) -> Result<String> {
        sqlx::query_scalar(
            "SELECT Id FROM Agents WHERE SessionId=?1 AND (Id=?2 OR Name=?2) ORDER BY Id<>?2 LIMIT 1",
        )
        .bind(Session)
        .bind(Agent)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .ok_or_else(NotFound)
    }
    /// The Agent an execution belongs to.
    pub async fn ExecutionAgent(&self, Execution: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT AgentId FROM AgentExecutions WHERE Id=?")
            .bind(Execution)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)
    }
}
