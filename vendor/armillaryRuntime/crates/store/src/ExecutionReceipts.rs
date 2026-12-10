//! Node-local execution identities survive lost replies and process restarts.
use super::*;

fn missing() -> Fault {
    Fault::new("execution.notFound", "The execution ticket is absent")
}

fn receipt(view: &ExecutionView) -> Result<String> {
    let raw = encode(view)?;
    if raw.len() > LimitExecutionReceiptBytes as usize {
        return Err(Fault::new(
            "execution.limit",
            "Execution receipt exceeds its limit",
        ));
    }
    Ok(raw)
}

impl Store {
    pub async fn repeatedExecution(
        &self,
        owner: &str,
        id: &str,
        fingerprint: &str,
    ) -> Result<Option<ExecutionView>> {
        let row = sqlx::query(
            "SELECT RequestDigest,Body FROM RemoteExecutions WHERE PrincipalId=? AND Id=?",
        )
        .bind(owner)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?;
        row.map(|row| {
            if row.get::<String, _>("RequestDigest") != fingerprint {
                return Err(Fault::new(
                    "execution.conflict",
                    "Execution identity already has a different request",
                ));
            }
            decode(row.get("Body"))
        })
        .transpose()
    }

    pub async fn recordExecution(
        &self,
        owner: &str,
        fingerprint: &str,
        view: &ExecutionView,
    ) -> Result<(ExecutionView, bool)> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let previous =
            sqlx::query("SELECT PrincipalId,RequestDigest,Body FROM RemoteExecutions WHERE Id=?")
                .bind(&view.id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if let Some(row) = previous {
            if row.get::<String, _>("PrincipalId") != owner {
                return Err(missing());
            }
            if row.get::<String, _>("RequestDigest") != fingerprint {
                return Err(Fault::new(
                    "execution.conflict",
                    "Execution identity already has a different request",
                ));
            }
            return Ok((decode(row.get("Body"))?, false));
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM RemoteExecutions")
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if count >= LimitExecutionTickets as i64 {
            return Err(Fault::new(
                "execution.capacity",
                "The node execution receipt limit was reached",
            ));
        }
        sqlx::query(
            "INSERT INTO RemoteExecutions(Id,PrincipalId,RequestDigest,Body) VALUES(?,?,?,?)",
        )
        .bind(&view.id)
        .bind(owner)
        .bind(fingerprint)
        .bind(receipt(view)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok((view.clone(), true))
    }

    pub async fn executionReceipt(&self, owner: &str, id: &str) -> Result<ExecutionView> {
        let raw: String =
            sqlx::query_scalar("SELECT Body FROM RemoteExecutions WHERE PrincipalId=? AND Id=?")
                .bind(owner)
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?
                .ok_or_else(missing)?;
        decode(&raw)
    }

    pub async fn updateExecution(
        &self,
        owner: &str,
        id: &str,
        update: impl FnOnce(&mut ExecutionView) -> Result<()>,
    ) -> Result<ExecutionView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let raw: String =
            sqlx::query_scalar("SELECT Body FROM RemoteExecutions WHERE PrincipalId=? AND Id=?")
                .bind(owner)
                .bind(id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
                .ok_or_else(missing)?;
        let mut view = decode(&raw)?;
        update(&mut view)?;
        sqlx::query("UPDATE RemoteExecutions SET Body=? WHERE PrincipalId=? AND Id=?")
            .bind(receipt(&view)?)
            .bind(owner)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }

    pub async fn recoverExecutions(&self) -> Result<()> {
        let _lock = self.write.lock().await;
        sqlx::query(
            "UPDATE RemoteExecutions SET Body=json_set(Body,'$.state','unresolved','$.faultCode','execution.interrupted')
             WHERE json_extract(Body,'$.state') IN ('accepted','running')",
        )
        .execute(&self.pool)
        .await
        .map_err(database)?;
        Ok(())
    }
}
