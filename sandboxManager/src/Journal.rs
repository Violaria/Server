//! Local to the hypervisor. An Unknown receipt is committed before a call
//! can leave this process. Its unique instance claim survives cancellation.
use super::*;
use sqlx::{
    Connection, SqliteConnection,
    sqlite::{SqliteConnectOptions, SqliteSynchronous},
};
use tokio::sync::Mutex;

pub(super) struct Journal(Mutex<SqliteConnection>);

pub(super) enum Claim {
    New,
    Replay(Box<SandboxReceipt>),
}

const Schema: &str = "
CREATE TABLE Authority(ManagerId TEXT PRIMARY KEY NOT NULL);
CREATE TABLE Receipts(
    Id TEXT PRIMARY KEY NOT NULL,
    ApprovalId TEXT NOT NULL UNIQUE,
    InstanceId TEXT NOT NULL,
    SandboxId TEXT NOT NULL,
    Outcome TEXT NOT NULL CHECK (Outcome IN ('Unknown','Succeeded','Failed')),
    CreationDigest TEXT,
    Body BLOB NOT NULL
);
CREATE INDEX Creations ON Receipts(CreationDigest) WHERE CreationDigest IS NOT NULL;
CREATE UNIQUE INDEX InstanceBusy ON Receipts(InstanceId) WHERE Outcome='Unknown';
CREATE UNIQUE INDEX SandboxBusy ON Receipts(SandboxId) WHERE Outcome='Unknown';
PRAGMA user_version=1;";

fn Database(_: sqlx::Error) -> Fault {
    Unavailable()
}

impl Journal {
    pub(super) async fn Open(Path: &Path, Manager: &str) -> Result<Self> {
        if !Path.is_absolute() || Path.is_symlink() {
            return Err(Invalid());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
            let File = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(Path)
                .map_err(|_| Unavailable())?;
            let Info = File.metadata().map_err(|_| Invalid())?;
            if !Info.is_file() || Info.mode() & 0o077 != 0 || Info.nlink() != 1 {
                return Err(Invalid());
            }
        }
        let Options = SqliteConnectOptions::new()
            .filename(Path)
            .create_if_missing(true)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(Timeout);
        let mut Db = SqliteConnection::connect_with(&Options)
            .await
            .map_err(Database)?;
        let mut Tx = Db.begin_with("BEGIN IMMEDIATE").await.map_err(Database)?;
        let Version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&mut *Tx)
            .await
            .map_err(Database)?;
        if Version == 0 {
            let Objects: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_schema")
                .fetch_one(&mut *Tx)
                .await
                .map_err(Database)?;
            if Objects != 0 {
                return Err(Invalid());
            }
            sqlx::raw_sql(Schema)
                .execute(&mut *Tx)
                .await
                .map_err(Database)?;
            sqlx::query("INSERT INTO Authority VALUES(?)")
                .bind(Manager)
                .execute(&mut *Tx)
                .await
                .map_err(Database)?;
        } else if Version != 1 {
            return Err(Invalid());
        }
        let Owner: String = sqlx::query_scalar("SELECT ManagerId FROM Authority")
            .fetch_one(&mut *Tx)
            .await
            .map_err(Database)?;
        if Owner != Manager {
            return Err(Invalid());
        }
        Tx.commit().await.map_err(Database)?;
        Ok(Self(Mutex::new(Db)))
    }

    async fn Get(Db: &mut SqliteConnection, Id: &str) -> Result<Option<SandboxReceipt>> {
        let Found: Option<(Vec<u8>, String, String, String, String)> = sqlx::query_as(
            "SELECT Body,Outcome,ApprovalId,InstanceId,SandboxId FROM Receipts WHERE Id=?",
        )
        .bind(Id)
        .fetch_optional(Db)
        .await
        .map_err(Database)?;
        let Some((Body, Outcome, Approval, Instance, Sandbox)) = Found else {
            return Ok(None);
        };
        let Receipt: SandboxReceipt = Decode("SandboxReceipt", &Body)?;
        let Intent = &Receipt.Intent;
        if Receipt.Outcome != Outcome
            || Intent.Operation.Id != Id
            || Intent.ApprovalId != Approval
            || Intent.InstanceId != Instance
            || Intent.Operation.SandboxId != Sandbox
        {
            return Err(Invalid());
        }
        Ok(Some(Receipt))
    }

    /// A crash may leave either state on disk for an Unknown creation.
    /// The existing unique claim keeps that instance frozen in both cases.
    pub(super) async fn VerifyLayer(
        &self,
        Target: &SandboxAssignment,
        Present: bool,
    ) -> Result<()> {
        let Digest = ParametersDigest(Target, &SandboxAction::Create)?;
        let mut Db = self.0.lock().await;
        let Destroyed: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Receipts WHERE InstanceId=? AND Outcome='Succeeded'
            AND json_extract(CAST(Body AS TEXT),'$.Intent.Operation.Action')='Destroy'
            AND json_extract(CAST(Body AS TEXT),'$.Intent.Operation.ExpectedGeneration')=?)",
        )
        .bind(&Target.Identity.InstanceId)
        .bind(Target.Identity.Generation as i64)
        .fetch_one(&mut *Db)
        .await
        .map_err(Database)?;
        if Destroyed {
            return if Present { Err(Invalid()) } else { Ok(()) };
        }
        let Records: Vec<String> = sqlx::query_scalar(
            "SELECT Id FROM Receipts WHERE CreationDigest=? AND Outcome!='Failed' LIMIT 2",
        )
        .bind(&Digest)
        .fetch_all(&mut *Db)
        .await
        .map_err(Database)?;
        let Id = match Records.as_slice() {
            [] if !Present => return Ok(()),
            [Id] => Id,
            _ => return Err(Invalid()),
        };
        let Receipt = Self::Get(&mut Db, Id).await?.ok_or_else(Invalid)?;
        let Op = &Receipt.Intent.Operation;
        if Receipt.Intent.InstanceId != Target.Identity.InstanceId
            || Op.SandboxId != Target.SandboxId
            || !match Op.Action {
                SandboxAction::Create => {
                    Op.ExpectedGeneration == Target.Identity.Generation
                        && Op.ParametersDigest == Digest
                }
                SandboxAction::Reset => {
                    Receipt
                        .Intent
                        .Retirement
                        .as_ref()
                        .and_then(|Plan| Plan.Replacement.as_ref())
                        == Some(&Target.Identity)
                        && Op.ExpectedGeneration.checked_add(1) == Some(Target.Identity.Generation)
                }
                _ => false,
            }
            || (!Present && Receipt.Outcome != "Unknown")
        {
            return Err(Invalid());
        }
        Ok(())
    }

    pub(super) async fn Busy(&self, Target: &SandboxAssignment) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Receipts WHERE Outcome='Unknown' AND (SandboxId=? OR InstanceId=?))")
            .bind(&Target.SandboxId)
            .bind(&Target.Identity.InstanceId)
            .fetch_one(&mut *self.0.lock().await).await.map_err(Database)
    }

    /// The starts and stops of an instance whose outcome is unknown.
    pub(super) async fn UnknownPower(&self, InstanceId: &str) -> Result<Vec<SandboxReceipt>> {
        let mut Db = self.0.lock().await;
        let Ids: Vec<String> = sqlx::query_scalar(
            "SELECT Id FROM Receipts WHERE InstanceId=? AND Outcome='Unknown'
            AND json_extract(CAST(Body AS TEXT),'$.Intent.Operation.Action') IN ('Start','Stop')",
        )
        .bind(InstanceId)
        .fetch_all(&mut *Db)
        .await
        .map_err(Database)?;
        let mut Found = Vec::new();
        for Id in Ids {
            Found.push(Self::Get(&mut Db, &Id).await?.ok_or_else(Invalid)?);
        }
        Ok(Found)
    }

    pub(super) async fn Find(&self, Id: &str) -> Result<Option<SandboxReceipt>> {
        Self::Get(&mut *self.0.lock().await, Id).await
    }

    /// The latest power change of an instance that has not provably failed.
    pub(super) async fn LatestPower(&self, InstanceId: &str) -> Result<Option<String>> {
        sqlx::query_scalar(
            "SELECT Id FROM Receipts WHERE InstanceId=? AND Outcome!='Failed'
            AND json_extract(CAST(Body AS TEXT),'$.Intent.Operation.Action') IN ('Start','Stop','Reset','Destroy')
            ORDER BY rowid DESC LIMIT 1",
        )
        .bind(InstanceId)
        .fetch_optional(&mut *self.0.lock().await)
        .await
        .map_err(Database)
    }

    pub(super) async fn Receipt(&self, Id: &str) -> Result<SandboxReceipt> {
        Self::Get(&mut *self.0.lock().await, Id)
            .await?
            .ok_or_else(Absent)
    }

    pub(super) async fn Claim(
        &self,
        Intent: &SandboxIntent,
        Replacement: Option<String>,
        Check: impl FnOnce() -> Result<()> + Send,
    ) -> Result<Claim> {
        let mut Db = self.0.lock().await;
        let mut Tx = Db.begin_with("BEGIN IMMEDIATE").await.map_err(Database)?;
        let Id = &Intent.Operation.Id;
        if let Some(Previous) = Self::Get(&mut Tx, Id).await? {
            if &Previous.Intent != Intent {
                return Err(Conflict());
            }
            Tx.commit().await.map_err(Database)?;
            return Ok(Claim::Replay(Box::new(Previous)));
        }
        Check()?;
        let Retired: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Receipts WHERE InstanceId=? AND Outcome='Succeeded'
            AND json_extract(CAST(Body AS TEXT),'$.Intent.Operation.Action') IN ('Reset','Destroy')
            AND json_extract(CAST(Body AS TEXT),'$.Intent.Operation.ExpectedGeneration')>=?)",
        )
        .bind(&Intent.InstanceId)
        .bind(Intent.Operation.ExpectedGeneration as i64)
        .fetch_one(&mut *Tx)
        .await
        .map_err(Database)?;
        if Retired {
            return Err(Conflict());
        }
        let Taken: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Receipts WHERE ApprovalId=?)")
                .bind(&Intent.ApprovalId)
                .fetch_one(&mut *Tx)
                .await
                .map_err(Database)?;
        if Taken {
            return Err(Conflict());
        }
        let Count: i64 = sqlx::query_scalar("SELECT count(*) FROM Receipts")
            .fetch_one(&mut *Tx)
            .await
            .map_err(Database)?;
        if Count >= LimitSandboxManagerLedgerEntries as i64 {
            return Err(Fault::New(
                "Sandbox.Capacity",
                "Manager receipt limit reached",
            ));
        }
        let Receipt = SandboxReceipt {
            Intent: Intent.clone(),
            Outcome: "Unknown".into(),
        };
        let Written = sqlx::query(
            "INSERT INTO Receipts VALUES(?,?,?,?,'Unknown',?,?) ON CONFLICT DO NOTHING",
        )
        .bind(Id)
        .bind(&Intent.ApprovalId)
        .bind(&Intent.InstanceId)
        .bind(&Intent.Operation.SandboxId)
        .bind(
            (Intent.Operation.Action == SandboxAction::Create)
                .then_some(&Intent.Operation.ParametersDigest)
                .or(Replacement.as_ref()),
        )
        .bind(Encode(&Receipt)?)
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
        if Written.rows_affected() != 1 {
            return Err(Fault::New("Sandbox.Busy", "A previous result is unknown"));
        }
        Tx.commit().await.map_err(Database)?;
        Ok(Claim::New)
    }

    pub(super) async fn Finish(&self, Receipt: &SandboxReceipt) -> Result<()> {
        let Changed =
            sqlx::query("UPDATE Receipts SET Outcome=?,Body=? WHERE Id=? AND Outcome='Unknown'")
                .bind(&Receipt.Outcome)
                .bind(Encode(Receipt)?)
                .bind(&Receipt.Intent.Operation.Id)
                .execute(&mut *self.0.lock().await)
                .await
                .map_err(Database)?;
        if Changed.rows_affected() != 1 {
            return Err(Conflict());
        }
        Ok(())
    }
}
