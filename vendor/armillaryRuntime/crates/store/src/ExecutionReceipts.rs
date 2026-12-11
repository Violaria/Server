//! Node-local execution identities survive lost replies and process restarts.
use super::*;

fn Missing() -> Fault {
    Fault::New("Execution.NotFound", "The execution ticket is absent")
}

fn Receipt(View: &ExecutionView) -> Result<String> {
    let Raw = Encode(View)?;
    if Raw.len() > LimitExecutionReceiptBytes as usize {
        return Err(Fault::New(
            "Execution.Limit",
            "Execution receipt exceeds its limit",
        ));
    }
    Ok(Raw)
}

impl Store {
    pub async fn RepeatedExecution(
        &self,
        Owner: &str,
        Id: &str,
        Fingerprint: &str,
    ) -> Result<Option<ExecutionView>> {
        let Row = sqlx::query(
            "SELECT RequestDigest,Body FROM RemoteExecutions WHERE PrincipalId=? AND Id=?",
        )
        .bind(Owner)
        .bind(Id)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?;
        Row.map(|Row| {
            if Row.get::<String, _>("RequestDigest") != Fingerprint {
                return Err(Fault::New(
                    "Execution.Conflict",
                    "Execution identity already has a different request",
                ));
            }
            Decode(Row.get("Body"))
        })
        .transpose()
    }

    pub async fn RecordExecution(
        &self,
        Owner: &str,
        Fingerprint: &str,
        View: &ExecutionView,
    ) -> Result<(ExecutionView, bool)> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Previous =
            sqlx::query("SELECT PrincipalId,RequestDigest,Body FROM RemoteExecutions WHERE Id=?")
                .bind(&View.Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if let Some(Row) = Previous {
            if Row.get::<String, _>("PrincipalId") != Owner {
                return Err(Missing());
            }
            if Row.get::<String, _>("RequestDigest") != Fingerprint {
                return Err(Fault::New(
                    "Execution.Conflict",
                    "Execution identity already has a different request",
                ));
            }
            return Ok((Decode(Row.get("Body"))?, false));
        }
        let Count: i64 = sqlx::query_scalar("SELECT count(*) FROM RemoteExecutions")
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Count >= LimitExecutionTickets as i64 {
            return Err(Fault::New(
                "Execution.Capacity",
                "The node execution receipt limit was reached",
            ));
        }
        sqlx::query(
            "INSERT INTO RemoteExecutions(Id,PrincipalId,RequestDigest,Body) VALUES(?,?,?,?)",
        )
        .bind(&View.Id)
        .bind(Owner)
        .bind(Fingerprint)
        .bind(Receipt(View)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok((View.clone(), true))
    }

    pub async fn ExecutionReceipt(&self, Owner: &str, Id: &str) -> Result<ExecutionView> {
        let Raw: String =
            sqlx::query_scalar("SELECT Body FROM RemoteExecutions WHERE PrincipalId=? AND Id=?")
                .bind(Owner)
                .bind(Id)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?
                .ok_or_else(Missing)?;
        Decode(&Raw)
    }

    pub async fn UpdateExecution(
        &self,
        Owner: &str,
        Id: &str,
        Update: impl FnOnce(&mut ExecutionView) -> Result<()>,
    ) -> Result<ExecutionView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Raw: String =
            sqlx::query_scalar("SELECT Body FROM RemoteExecutions WHERE PrincipalId=? AND Id=?")
                .bind(Owner)
                .bind(Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
                .ok_or_else(Missing)?;
        let mut View = Decode(&Raw)?;
        Update(&mut View)?;
        sqlx::query("UPDATE RemoteExecutions SET Body=? WHERE PrincipalId=? AND Id=?")
            .bind(Receipt(&View)?)
            .bind(Owner)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(View)
    }

    pub async fn RecoverExecutions(&self) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query(
            "UPDATE RemoteExecutions SET Body=json_set(Body,'$.State','Unresolved','$.FaultCode','Execution.Interrupted')
             WHERE json_extract(Body,'$.State') IN ('Accepted','Running')",
        )
        .execute(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(())
    }
}
