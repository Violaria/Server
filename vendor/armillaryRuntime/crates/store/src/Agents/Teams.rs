use super::*;

/// A member of a team and the state of its latest execution.
#[derive(Clone, Debug, serde::Serialize)]
pub struct TeamMember {
    pub agentId: String,
    pub name: Option<String>,
    pub state: Option<String>,
}

fn teamNotFound(team: &str) -> Fault {
    Fault::new("agent.teamNotFound", "The Session has no such team").param("team", team)
}

/// Refuses a team the Session does not have or has ended.
pub(super) async fn requireTeam(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    team: &str,
) -> Result<()> {
    let ended: Option<bool> =
        sqlx::query_scalar("SELECT Ended FROM AgentTeams WHERE SessionId=? AND Name=?")
            .bind(session)
            .bind(team)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    match ended {
        None => Err(teamNotFound(team)),
        Some(true) => Err(Fault::new("agent.teamState", "The team has ended").param("team", team)),
        Some(false) => Ok(()),
    }
}

impl Store {
    /// Makes a team. A repeated request with its key answers as the first did.
    pub async fn createTeam(
        &self,
        session: &str,
        keyValue: &str,
        team: &str,
        description: Option<&str>,
    ) -> Result<()> {
        key(keyValue)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let root = sessionTransaction(&mut transaction, session, true).await?;
        let policy = Agents::policy(&root)?;
        let taken: Option<String> =
            sqlx::query_scalar("SELECT IdemKey FROM AgentTeams WHERE SessionId=? AND Name=?")
                .bind(session)
                .bind(team)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if let Some(previous) = taken {
            return if previous == keyValue {
                Ok(())
            } else {
                Err(Fault::new(
                    "agent.nameConflict",
                    "The Session has or had a team of this name",
                ))
            };
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM AgentTeams WHERE SessionId=?")
            .bind(session)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if count >= policy.maxAgents as i64 {
            return Err(Fault::new(
                "agent.capacity",
                "Session Agent capacity is exhausted",
            ));
        }
        sqlx::query(
            "INSERT INTO AgentTeams(SessionId,Name,Description,IdemKey,CreatedAt) VALUES(?,?,?,?,?)",
        )
        .bind(session)
        .bind(team)
        .bind(description)
        .bind(keyValue)
        .bind(now())
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        notice(
            &mut transaction,
            session,
            "team",
            json!({"team":team,"state":"active"}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// The members of a team, ended or not.
    pub async fn teamMembers(&self, session: &str, team: &str) -> Result<Vec<TeamMember>> {
        let known: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM AgentTeams WHERE SessionId=? AND Name=?)",
        )
        .bind(session)
        .bind(team)
        .fetch_one(&self.pool)
        .await
        .map_err(database)?;
        if !known {
            return Err(teamNotFound(team));
        }
        Ok(sqlx::query(
            "SELECT a.Id,a.Name,(SELECT e.State FROM AgentExecutions e WHERE e.AgentId=a.Id ORDER BY e.Ordinal DESC LIMIT 1) AS State
              FROM Agents a WHERE a.SessionId=? AND json_extract(a.Body,'$.team')=? ORDER BY a.rowid",
        )
        .bind(session)
        .bind(team)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(|row| TeamMember {
            agentId: row.get("Id"),
            name: row.get("Name"),
            state: row.get("State"),
        })
        .collect())
    }
    /// Refuses a team the Session does not have or has ended.
    pub async fn requireTeam(&self, session: &str, team: &str) -> Result<()> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        requireTeam(&mut transaction, session, team).await
    }
    /// Ends a team; ending it again changes nothing.
    pub async fn endTeam(&self, session: &str, team: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let ended = sqlx::query("UPDATE AgentTeams SET Ended=1 WHERE SessionId=? AND Name=?")
            .bind(session)
            .bind(team)
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected();
        if ended == 0 {
            return Err(teamNotFound(team));
        }
        notice(
            &mut transaction,
            session,
            "team",
            json!({"team":team,"state":"ended"}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// The Agent of the Session with this ID, or else this name.
    pub async fn agentNamed(&self, session: &str, agent: &str) -> Result<String> {
        sqlx::query_scalar(
            "SELECT Id FROM Agents WHERE SessionId=?1 AND (Id=?2 OR Name=?2) ORDER BY Id<>?2 LIMIT 1",
        )
        .bind(session)
        .bind(agent)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        .ok_or_else(notFound)
    }
    /// The Agent an execution belongs to.
    pub async fn executionAgent(&self, execution: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT AgentId FROM AgentExecutions WHERE Id=?")
            .bind(execution)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)
    }
}
