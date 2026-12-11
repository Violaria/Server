use super::*;
impl Store {
    pub async fn RecoverCrons(&self, Now: u64) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Rows=sqlx::query("SELECT c.* FROM SessionCrons c WHERE c.State IN ('Scheduled','Missed','Blocked') ORDER BY c.Ordinal").fetch_all(&mut **Transaction).await.map_err(Database)?;
        let mut Owners = std::collections::BTreeSet::new();
        for Row in Rows {
            let Task = RowView(&Row)?;
            let Owner: String = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
                .bind(&Task.SessionId)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
            let State = if matches!(Owner.as_str(), "Closing" | "Closed") {
                "Deleted"
            } else if !Task.Durable {
                "Stopped"
            } else if Task.ExpiresAtUnixMs != 0 && Task.ExpiresAtUnixMs <= Now {
                "Expired"
            } else if Task.State == "Scheduled"
                && !Task.Recurring
                && Task.NextDueUnixMs.is_some_and(|Due| Due < Now)
            {
                "Missed"
            } else {
                &Task.State
            };
            if State != Task.State {
                let Next = if State == "Missed" {
                    Task.NextDueUnixMs.map(|Due| Due as i64)
                } else {
                    None
                };
                sqlx::query("UPDATE SessionCrons SET State=?,NextMs=? WHERE Id=?")
                    .bind(State)
                    .bind(Next)
                    .bind(&Task.Id)
                    .execute(&mut **Transaction)
                    .await
                    .map_err(Database)?;
                StateEvent(&mut Transaction, &Task.SessionId, &Task.Id, State).await?;
            }
            if Task.Durable
                && matches!(State, "Scheduled" | "Missed" | "Blocked")
                && Owner == "Active"
            {
                Owners.insert(Task.SessionId);
            }
        }
        for Session in Owners {
            sqlx::query("UPDATE Sessions SET State='Paused' WHERE Id=? AND State='Active'")
                .bind(&Session)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            EventTransaction(
                &mut Transaction,
                &Session,
                None,
                None,
                "Session.State",
                json!({"State":"Paused"}),
            )
            .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
