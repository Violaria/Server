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
        sqlx::query_scalar("SELECT ended FROM agentTeams WHERE sessionId=? AND name=?")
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
        let policy = agents::policy(&root)?;
        let taken: Option<String> =
            sqlx::query_scalar("SELECT idemKey FROM agentTeams WHERE sessionId=? AND name=?")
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
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM agentTeams WHERE sessionId=?")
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
            "INSERT INTO agentTeams(sessionId,name,description,idemKey,createdAt) VALUES(?,?,?,?,?)",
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
            "SELECT EXISTS(SELECT 1 FROM agentTeams WHERE sessionId=? AND name=?)",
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
            "SELECT a.id,a.name,(SELECT e.state FROM agentExecutions e WHERE e.agentId=a.id ORDER BY e.ordinal DESC LIMIT 1) AS state
              FROM agents a WHERE a.sessionId=? AND json_extract(a.body,'$.team')=? ORDER BY a.rowid",
        )
        .bind(session)
        .bind(team)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(|row| TeamMember {
            agentId: row.get("id"),
            name: row.get("name"),
            state: row.get("state"),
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
        let ended = sqlx::query("UPDATE agentTeams SET ended=1 WHERE sessionId=? AND name=?")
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
            "SELECT id FROM agents WHERE sessionId=?1 AND (id=?2 OR name=?2) ORDER BY id<>?2 LIMIT 1",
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
        sqlx::query_scalar("SELECT agentId FROM agentExecutions WHERE id=?")
            .bind(execution)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)
    }
}
