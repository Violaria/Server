//! Claim first, then dispatch without holding the database lock. A lost
//! response leaves a durable claim, never a second opportunity to dispatch.
use super::*;
use SandboxOperationState as State;

fn Conflict() -> Fault {
    Fault::New(
        "Sandbox.OperationConflict",
        "Sandbox operation no longer matches",
    )
}

fn Changed(Count: u64) -> Result<()> {
    if Count != 1 {
        return Err(Conflict());
    }
    Ok(())
}

impl Store {
    pub async fn RequestSandboxOperation(
        &self,
        Entry: &SandboxAssignment,
        Op: &SandboxOperation,
    ) -> Result<()> {
        self.RequestSandboxOperationForMode(Entry, Op, &SandboxMode::Resident)
            .await
    }
    pub async fn RequestSandboxOperationForMode(
        &self,
        Entry: &SandboxAssignment,
        Op: &SandboxOperation,
        Mode: &SandboxMode,
    ) -> Result<()> {
        let _Guard = self.Write.Lock().await;
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let Id = &Entry.SandboxId;
        let Guest = &Entry.Identity;
        let Template = Encode(&Entry.Template)?;
        if Op.Action == SandboxAction::Create {
            sqlx::query("INSERT INTO Sandboxes(Id,Generation,PrincipalId,ManagerId,InstanceId,Template,Mode,State,DeviceId,FolderId)
                VALUES(?,?,?,?,?,? ,?,'Reserved',?,?) ON CONFLICT(Id) DO NOTHING")
                .bind(Id).bind(Guest.Generation as i64).bind(&Guest.PrincipalId)
                .bind(&Guest.ManagerId).bind(&Guest.InstanceId).bind(&Template).bind(Wire(Mode)?)
                .bind(&Guest.DeviceId).bind(&Guest.FolderId)
                .execute(&mut *Tx).await.map_err(Database)?;
        }
        let Action = Wire(&Op.Action)?;
        let Result=sqlx::query("INSERT INTO SandboxOperations(Id,SandboxId,ExpectedGeneration,PrincipalId,Action,ParametersDigest,State)
            SELECT ?,Id,Generation,?,?,?,'Pending' FROM Sandboxes S
            WHERE Id=? AND Generation=? AND ManagerId=? AND InstanceId=? AND PrincipalId=?
            AND DeviceId=? AND FolderId=? AND Template=? AND Mode=?
            AND ((?='Create' AND State='Reserved') OR (? IN ('Start','Reset','Destroy') AND State='Stopped')
                OR (?='Stop' AND State IN ('Ready','Starting')))
            AND NOT (?='Start' AND S.Mode='Exclusive' AND EXISTS(SELECT 1 FROM SandboxSessions B WHERE B.SandboxId=S.Id AND B.Generation=S.Generation))
            AND NOT EXISTS(SELECT 1 FROM SandboxOperations WHERE SandboxId=S.Id AND State IN ('Pending','Approved','Dispatched','Unknown'))
            AND (?='Stop' OR NOT EXISTS(SELECT 1 FROM SandboxLeases WHERE SandboxId=S.Id AND ReleasedAt IS NULL))
            AND NOT EXISTS(SELECT 1 FROM SandboxDecisions D JOIN SandboxOperations O ON D.OperationId=O.Id
                WHERE O.SandboxId=S.Id AND O.ExpectedGeneration=S.Generation AND D.Assignment<>?)")
            .bind(&Op.Id).bind(&Op.PrincipalId).bind(&Action).bind(&Op.ParametersDigest)
            .bind(Id).bind(Guest.Generation as i64).bind(&Guest.ManagerId).bind(&Guest.InstanceId)
            .bind(&Guest.PrincipalId).bind(&Guest.DeviceId).bind(&Guest.FolderId).bind(Template).bind(Wire(Mode)?)
            .bind(&Action).bind(&Action).bind(&Action).bind(&Action).bind(&Action).bind(Encode(Entry)?)
            .execute(&mut *Tx).await.map_err(Database)?;
        Changed(Result.rows_affected())?;
        Tx.commit().await.map_err(Database)
    }

    pub async fn ApproveSandboxOperation(
        &self,
        Entry: &SandboxAssignment,
        Intent: &SandboxIntent,
        Approver: &str,
    ) -> Result<()> {
        let Op = &Intent.Operation;
        let _Guard = self.Write.Lock().await;
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let Result=sqlx::query("UPDATE SandboxOperations SET State='Approved',ApprovalId=? WHERE Id=?
            AND SandboxId=? AND PrincipalId=? AND Action=? AND ParametersDigest=? AND ExpectedGeneration=?
            AND State='Pending' AND ?>unixepoch('subsec')*1000")
            .bind(&Intent.ApprovalId).bind(&Op.Id).bind(&Op.SandboxId).bind(&Op.PrincipalId)
            .bind(Wire(&Op.Action)?).bind(&Op.ParametersDigest).bind(Op.ExpectedGeneration as i64)
            .bind(Intent.ApprovalExpiresAtUnixMs as i64).execute(&mut *Tx).await.map_err(Database)?;
        Changed(Result.rows_affected())?;
        sqlx::query(
            "INSERT INTO SandboxDecisions(OperationId,Approver,Assignment,Intent) VALUES(?,?,?,?)",
        )
        .bind(&Op.Id)
        .bind(Approver)
        .bind(Encode(Entry)?)
        .bind(Encode(Intent)?)
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
        Tx.commit().await.map_err(Database)
    }

    pub async fn ClaimSandboxOperation(
        &self,
        Entry: &SandboxAssignment,
        Intent: &SandboxIntent,
    ) -> Result<bool> {
        let _Guard = self.Write.Lock().await;
        let mut Tx = self
            .Pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(Database)?;
        let Retiring = matches!(
            Intent.Operation.Action,
            SandboxAction::Reset | SandboxAction::Destroy
        );
        if Retiring || Intent.Operation.Action == SandboxAction::Stop {
            Self::Drained(&mut Tx, Entry).await?;
        }
        let Result=sqlx::query("UPDATE SandboxOperations SET State=CASE WHEN ?>unixepoch('subsec')*1000 THEN 'Dispatched' ELSE 'Expired' END
            WHERE Id=? AND State='Approved' AND EXISTS(SELECT 1 FROM SandboxDecisions
                WHERE OperationId=SandboxOperations.Id AND Assignment=? AND Intent=?)
            AND (Action='Stop' OR NOT EXISTS(SELECT 1 FROM SandboxLeases L WHERE L.SandboxId=SandboxOperations.SandboxId AND L.ReleasedAt IS NULL))
            RETURNING State")
            .bind(Intent.ApprovalExpiresAtUnixMs as i64).bind(&Intent.Operation.Id)
            .bind(Encode(Entry)?).bind(Encode(Intent)?).fetch_optional(&mut *Tx).await.map_err(Database)?;
        let State = Result.map(|Row| Row.get::<String, _>("State"));
        if State.as_deref() == Some("Dispatched") && Retiring {
            let Target = &Entry.Identity;
            let Valid: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM Devices WHERE Id=? AND PrincipalId=? AND KeyId=?)",
            )
            .bind(&Target.DeviceId)
            .bind(&Target.PrincipalId)
            .bind(&Target.KeyId)
            .fetch_one(&mut *Tx)
            .await
            .map_err(Database)?;
            if !Valid {
                return Err(Conflict());
            }
            Devices::RevokeCredential(&mut Tx, &Target.DeviceId).await?;
            Changed(sqlx::query("UPDATE Devices SET RevokedAt=coalesce(RevokedAt,strftime('%Y-%m-%dT%H:%M:%fZ','now')) WHERE Id=? AND KeyId=?").bind(&Target.DeviceId).bind(&Target.KeyId).execute(&mut *Tx).await.map_err(Database)?.rows_affected())?;
        }
        Tx.commit().await.map_err(Database)?;
        match State.as_deref() {
            Some("Dispatched") => Ok(true),
            Some("Expired") => Err(Fault::New("Sandbox.ApprovalExpired", "Approval expired")),
            _ => Ok(false),
        }
    }

    pub async fn SandboxDecision(
        &self,
        Entry: &SandboxAssignment,
        Id: &str,
    ) -> Result<(SandboxIntent, State, Option<SandboxReceipt>)> {
        let Row = sqlx::query(
            "SELECT D.Intent,O.State,O.Receipt FROM SandboxDecisions D JOIN SandboxOperations O
            ON O.Id=D.OperationId WHERE D.Assignment=? AND O.Id=?",
        )
        .bind(Encode(Entry)?)
        .bind(Id)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .ok_or_else(Conflict)?;
        Ok((
            Decode(Row.get("Intent"))?,
            Decode(&Encode(&Row.get::<&str, _>("State"))?)?,
            Row.get::<Option<&str>, _>("Receipt")
                .map(Decode)
                .transpose()?,
        ))
    }

    pub async fn FinishSandboxOperation(
        &self,
        Entry: &SandboxAssignment,
        Receipt: &SandboxReceipt,
    ) -> Result<()> {
        let Intent = &Receipt.Intent;
        let Op = &Intent.Operation;
        let Next = match Receipt.Outcome.as_str() {
            "Unknown" | "Failed" => None,
            "Succeeded" => Some(match Op.Action {
                SandboxAction::Create | SandboxAction::Stop => "Stopped",
                SandboxAction::Start => "Starting",
                SandboxAction::Reset => "Stopped",
                SandboxAction::Destroy => "Destroyed",
            }),
            _ => return Err(Conflict()),
        };
        let _Guard = self.Write.Lock().await;
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let ChangedState=sqlx::query("UPDATE SandboxOperations SET State=?,Receipt=? WHERE Id=? AND
            (State='Dispatched' OR (State='Unknown' AND ?<>'Unknown')) AND EXISTS
            (SELECT 1 FROM SandboxDecisions WHERE OperationId=SandboxOperations.Id AND Assignment=? AND Intent=?)")
            .bind(&Receipt.Outcome).bind(Encode(Receipt)?).bind(&Op.Id).bind(&Receipt.Outcome)
            .bind(Encode(Entry)?).bind(Encode(Intent)?)
            .execute(&mut *Tx).await.map_err(Database)?;
        if ChangedState.rows_affected() == 0 {
            let Same: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM SandboxOperations WHERE Id=? AND Receipt=?)",
            )
            .bind(&Op.Id)
            .bind(Encode(Receipt)?)
            .fetch_one(&mut *Tx)
            .await
            .map_err(Database)?;
            if !Same {
                return Err(Conflict());
            }
        } else if let Some(State) = Next {
            if Op.Action == SandboxAction::Reset {
                let Next = Intent
                    .Retirement
                    .as_ref()
                    .and_then(|P| P.Replacement.as_ref())
                    .ok_or_else(Conflict)?;
                Changed(sqlx::query("UPDATE Sandboxes SET Generation=?,DeviceId=?,FolderId=?,State='Stopped' WHERE Id=? AND Generation=? AND State='Stopped'")
                    .bind(Next.Generation as i64).bind(&Next.DeviceId).bind(&Next.FolderId).bind(&Op.SandboxId)
                    .bind(Op.ExpectedGeneration as i64).execute(&mut *Tx).await.map_err(Database)?.rows_affected())?;
                return Tx.commit().await.map_err(Database);
            }
            let Result = sqlx::query("UPDATE Sandboxes SET State=? WHERE Id=? AND Generation=?")
                .bind(State)
                .bind(&Op.SandboxId)
                .bind(Op.ExpectedGeneration as i64)
                .execute(&mut *Tx)
                .await
                .map_err(Database)?;
            Changed(Result.rows_affected())?;
        }
        Tx.commit().await.map_err(Database)
    }
}

impl Store {
    /// The start a running managed guest was approved with: the latest
    /// successful power change of the current generation, when it is a start.
    pub async fn ActiveSandboxStart(
        &self,
        Entry: &SandboxAssignment,
    ) -> Result<Option<SandboxIntent>> {
        let Receipt: Option<String> = sqlx::query_scalar(
            "SELECT O.Receipt FROM SandboxOperations O JOIN Sandboxes S ON S.Id=O.SandboxId
              WHERE O.SandboxId=? AND O.ExpectedGeneration=? AND S.Generation=O.ExpectedGeneration
              AND S.State IN ('Starting','Ready') AND O.State='Succeeded'
              AND O.Action IN ('Start','Stop','Reset','Destroy')
              ORDER BY O.rowid DESC LIMIT 1",
        )
        .bind(&Entry.SandboxId)
        .bind(Entry.Identity.Generation as i64)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?;
        let Some(Receipt) = Receipt else {
            return Ok(None);
        };
        let Receipt: SandboxReceipt = Decode(&Receipt)?;
        Ok((Receipt.Intent.Operation.Action == SandboxAction::Start
            && Receipt.Intent.InstanceId == Entry.Identity.InstanceId)
            .then_some(Receipt.Intent))
    }

    /// The public pairing a device's current key was enrolled with on this Host.
    pub async fn DevicePairingOrigin(
        &self,
        Device: &str,
        Key: &str,
        HostId: &str,
    ) -> Result<Option<String>> {
        sqlx::query_scalar(
            "SELECT PairingId FROM DevicePairingOrigins WHERE DeviceId=? AND KeyId=? AND HostId=?",
        )
        .bind(Device)
        .bind(Key)
        .bind(HostId)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)
    }

    /// Observed, independently confirmed guests may have no ledger entry.
    /// Once managed, a stale generation or any outstanding change freezes use.
    pub async fn SandboxCanProbe(&self, Id: &str, Target: &SandboxIdentity) -> Result<bool> {
        let Allowed:Option<bool>=sqlx::query_scalar("SELECT S.Generation=? AND S.ManagerId=? AND S.InstanceId=?
            AND S.PrincipalId=? AND S.DeviceId=? AND S.FolderId=? AND S.State IN ('Starting','Ready')
            AND NOT EXISTS(SELECT 1 FROM SandboxOperations O WHERE O.SandboxId=S.Id AND O.State IN ('Pending','Approved','Dispatched','Unknown'))
            FROM Sandboxes S WHERE S.Id=?")
            .bind(Target.Generation as i64).bind(&Target.ManagerId).bind(&Target.InstanceId).bind(&Target.PrincipalId)
            .bind(&Target.DeviceId).bind(&Target.FolderId).bind(Id).fetch_optional(&self.Pool).await.map_err(Database)?;
        Ok(Allowed != Some(false))
    }

    pub async fn CancelSandboxOperation(
        &self,
        Id: &str,
        Principal: &str,
        Sandbox: &str,
    ) -> Result<()> {
        let _Guard = self.Write.Lock().await;
        let Result=sqlx::query("UPDATE SandboxOperations SET State='Failed' WHERE Id=? AND PrincipalId=? AND SandboxId=?
            AND State IN ('Pending','Approved')").bind(Id).bind(Principal).bind(Sandbox)
            .execute(&self.Pool).await.map_err(Database)?;
        Changed(Result.rows_affected())
    }

    pub async fn UnresolvedSandboxOperations(
        &self,
        Entry: &SandboxAssignment,
    ) -> Result<Vec<String>> {
        sqlx::query_scalar(
            "SELECT O.Id FROM SandboxOperations O JOIN SandboxDecisions D ON O.Id=D.OperationId
            WHERE D.Assignment=? AND O.State IN ('Dispatched','Unknown') ORDER BY O.Id",
        )
        .bind(Encode(Entry)?)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)
    }
}

impl Store {
    async fn Drained(Db: &mut SqliteConnection, Entry: &SandboxAssignment) -> Result<()> {
        let Active:bool=sqlx::query_scalar("WITH Bound AS (
            SELECT SessionId FROM SandboxSessions WHERE SandboxId=?1 AND Generation=?2
            UNION SELECT Id FROM Sessions WHERE WorkspaceId=?3
        ) SELECT EXISTS(SELECT 1 FROM Runs WHERE SessionId IN Bound AND State NOT IN ('Completed','Failed','Cancelled','Interrupted'))
        OR EXISTS(SELECT 1 FROM Jobs WHERE (SessionId IN Bound OR json_extract(Preview,'$.Job.Prepared.Device.Id')=?4)
            AND State NOT IN ('Completed','Failed','Cancelled','Interrupted'))
        OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId IN Bound AND State NOT IN ('Completed','Failed','Cancelled','Interrupted'))
        OR EXISTS(SELECT 1 FROM ExecutionApprovals WHERE SessionId IN Bound AND State='Pending')
        OR EXISTS(SELECT 1 FROM Transfers WHERE (SourceDevice=?4 OR TargetDevice=?4) AND FinishedAt IS NULL)
        OR EXISTS(SELECT 1 FROM UnresolvedToolAttempts A JOIN Runs R ON A.OwnerKind='Run' AND A.OwnerId=R.Id WHERE R.SessionId IN Bound)
        OR EXISTS(SELECT 1 FROM UnresolvedToolAttempts A JOIN AgentExecutions E ON A.OwnerKind='Agent' AND A.OwnerId=E.Id WHERE E.SessionId IN Bound)
        OR EXISTS(SELECT 1 FROM UnresolvedToolAttempts A JOIN Jobs J ON A.OwnerKind='Workflow' AND A.OwnerId=J.Id WHERE J.SessionId IN Bound)")
            .bind(&Entry.SandboxId).bind(Entry.Identity.Generation as i64).bind(&Entry.Identity.FolderId)
            .bind(&Entry.Identity.DeviceId).fetch_one(Db).await.map_err(Database)?;
        if Active {
            return Err(Fault::New("Sandbox.Busy", "Outstanding sandbox work"));
        }
        Ok(())
    }
    pub async fn SandboxControlState(
        &self,
        Entry: &SandboxAssignment,
        Mode: &SandboxMode,
    ) -> Result<(SandboxState, Option<SandboxOperation>)> {
        let Target = &Entry.Identity;
        let Row=sqlx::query("SELECT S.Generation,S.DeviceId,S.FolderId,S.Mode,S.State AS Current,S.ManagerId,S.InstanceId,S.PrincipalId AS Guest,S.Template,O.Id,O.PrincipalId,O.Action,O.State,O.ParametersDigest
            FROM Sandboxes S LEFT JOIN SandboxOperations O ON O.SandboxId=S.Id AND O.State IN ('Pending','Approved','Dispatched','Unknown')
            WHERE S.Id=?").bind(&Entry.SandboxId).fetch_optional(&self.Pool).await.map_err(Database)?;
        let Some(Row) = Row else {
            return Ok((SandboxState::Reserved, None));
        };
        if Row.get::<i64, _>("Generation") != Target.Generation as i64
            || Row.get::<&str, _>("DeviceId") != Target.DeviceId
            || Row.get::<&str, _>("FolderId") != Target.FolderId
            || Row.get::<&str, _>("Mode") != Wire(Mode)?
            || Row.get::<&str, _>("ManagerId") != Target.ManagerId
            || Row.get::<&str, _>("InstanceId") != Target.InstanceId
            || Row.get::<&str, _>("Guest") != Target.PrincipalId
            || Row.get::<&str, _>("Template") != Encode(&Entry.Template)?
        {
            return Err(Conflict());
        }
        let Current = Decode(&Encode(&Row.get::<&str, _>("Current"))?)?;
        let Pending = if let Some(Id) = Row.get::<Option<String>, _>("Id") {
            Some(SandboxOperation {
                Id,
                SandboxId: Entry.SandboxId.clone(),
                ExpectedGeneration: Target.Generation,
                PrincipalId: Row.get("PrincipalId"),
                State: Decode(&Encode(&Row.get::<&str, _>("State"))?)?,
                Action: Decode(&Encode(&Row.get::<&str, _>("Action"))?)?,
                ParametersDigest: Row.get("ParametersDigest"),
            })
        } else {
            None
        };
        Ok((Current, Pending))
    }

    /// A crash after release must not drop an approved retirement. Only a
    /// matching historical lease can authorize recovery of a stopped layer.
    pub async fn SandboxRetained(&self, Entry: &SandboxAssignment) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM SandboxLeases L JOIN SandboxSessions B ON B.LeaseId=L.Id
           JOIN Sandboxes S ON S.Id=L.SandboxId AND S.Generation=L.Generation
           WHERE S.Id=? AND S.Generation=? AND S.State='Stopped' AND S.Mode='Exclusive'
           AND L.ReleasedAt IS NOT NULL AND B.Identity=? AND L.DeviceId=S.DeviceId AND L.FolderId=S.FolderId)")
           .bind(&Entry.SandboxId).bind(Entry.Identity.Generation as i64).bind(Encode(&Entry.Identity)?)
           .fetch_one(&self.Pool).await.map_err(Database)
    }
    pub async fn SandboxExportOwner(
        &self,
        Entry: &SandboxAssignment,
        Session: &str,
        Owner: &str,
    ) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM SandboxSessions WHERE SandboxId=? AND Generation=? AND SessionId=? AND PrincipalId=? AND DeviceId=? AND FolderId=?)")
          .bind(&Entry.SandboxId).bind(Entry.Identity.Generation as i64).bind(Session).bind(Owner)
          .bind(&Entry.Identity.DeviceId).bind(&Entry.Identity.FolderId).fetch_one(&self.Pool).await.map_err(Database)
    }
}
