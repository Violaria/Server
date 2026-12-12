use super::*;

const ContextBytes: i64 = 262144;
const ContextMessages: i64 = 512;

fn Invalid(Message: &str) -> Fault {
    Fault::New("Request.Invalid", Message)
}

fn MatchBranch(
    Lineage: Option<SessionLineage>,
    Parent: &str,
    Request: &SessionBranchRequest,
) -> Result<SessionLineage> {
    Lineage
        .filter(|Value| {
            Value.ParentSessionId == Parent && Value.ThroughMessageId == Request.ThroughMessageId
        })
        .ok_or_else(|| {
            Fault::New(
                "Idempotency.Conflict",
                "The branch key already selects another boundary",
            )
        })
}

impl Store {
    pub async fn ExistingBranch(
        &self,
        Target: &str,
        Parent: &str,
        Request: &SessionBranchRequest,
    ) -> Result<Option<SessionBranchReceipt>> {
        let Existing: Option<String> =
            sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
                .bind(Target)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        let Some(Existing) = Existing else {
            return Ok(None);
        };
        let Snapshot: SessionSnapshot = Decode(&Existing)?;
        let Lineage = MatchBranch(Snapshot.Lineage, Parent, Request)?;
        Ok(Some(SessionBranchReceipt {
            Session: self.Session(Target).await?,
            Lineage,
        }))
    }

    pub async fn CreateBranch(
        &self,
        Target: &str,
        Source: &SessionView,
        Request: &SessionBranchRequest,
        Snapshot: SessionSnapshot,
        Terms: &Sessions::SessionTerms,
    ) -> Result<SessionBranchReceipt> {
        self.CreateBoundBranch(Target, Source, Request, Snapshot, Terms, None)
            .await
    }

    pub async fn CreateBoundBranch(
        &self,
        Target: &str,
        Source: &SessionView,
        Request: &SessionBranchRequest,
        mut Snapshot: SessionSnapshot,
        Terms: &Sessions::SessionTerms,
        Binding: Option<&SandboxBinding>,
    ) -> Result<SessionBranchReceipt> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Parent = SandboxSessions::Current(&mut Transaction, &Source.Id).await?;
        if let Some(Parent) = Parent {
            let Child =
                Binding.ok_or_else(|| Invalid("Sandbox branch requires a new selection"))?;
            if Parent.PrincipalId != Child.PrincipalId
                || (Parent.Selection.Mode == SandboxMode::Exclusive
                    && (Child.Selection.Mode != SandboxMode::Exclusive
                        || Parent.Identity.DeviceId == Child.Identity.DeviceId))
            {
                return Err(Invalid("The branch requires a separate sandbox"));
            }
        } else if Binding.is_some() {
            return Err(Invalid("The source has no sandbox"));
        }
        let Existing: Option<String> =
            sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
                .bind(Target)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if let Some(Existing) = Existing {
            if let Some(Choice) = Binding {
                let Saved = SandboxSessions::Current(&mut Transaction, Target)
                    .await?
                    .ok_or_else(|| Invalid("Missing branch binding"))?;
                if !Saved.SameSelection(&Choice.Selection) {
                    return Err(Invalid("Branch sandbox changed"));
                }
            }
            let Snapshot: SessionSnapshot = Decode(&Existing)?;
            let Lineage = MatchBranch(Snapshot.Lineage, &Source.Id, Request)?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(SessionBranchReceipt {
                Session: self.Session(Target).await?,
                Lineage,
            });
        }

        let Through: i64 =
            sqlx::query_scalar("SELECT Ordinal FROM Messages WHERE SessionId=? AND Id=?")
                .bind(&Source.Id)
                .bind(&Request.ThroughMessageId)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
                .ok_or_else(|| Invalid("The branch boundary is not in the source Session"))?;
        let (Count, Bytes): (i64, i64) = sqlx::query_as(
            "SELECT count(*), coalesce(sum(Bytes),0) FROM (
                SELECT length(cast(Body AS BLOB)) AS Bytes FROM Messages
                WHERE SessionId=? AND Ordinal<=? ORDER BY Ordinal LIMIT ?
            )",
        )
        .bind(&Source.Id)
        .bind(Through)
        .bind(ContextMessages + 1)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Count > ContextMessages || Bytes > ContextBytes {
            return Err(Fault::New(
                "Request.TooLarge",
                "The selected branch history exceeds its limit",
            ));
        }
        let Rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT RunId,Body FROM Messages WHERE SessionId=? AND Ordinal<=? ORDER BY Ordinal",
        )
        .bind(&Source.Id)
        .bind(Through)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Originals: Vec<Message> = Rows
            .iter()
            .map(|(_, Body)| Decode(Body))
            .collect::<Result<_>>()?;
        let mut Context =
            ArmillaryServerPorts::Agents::ForkContext(&Originals, ContextBytes as u64)?;
        if Context.len() != Originals.len() {
            return Err(Invalid("The branch boundary ends inside a tool call round"));
        }
        ArmillaryServerPorts::Agents::ScopeForkSkills(&mut Context, &Snapshot);
        let Lineage = SessionLineage {
            ParentSessionId: Source.Id.clone(),
            ThroughMessageId: Request.ThroughMessageId.clone(),
            MessageCount: Context.len() as u64,
            SourceSha256: ArmillaryServerPorts::Compaction::SourceDigest(&Originals),
        };
        Snapshot.Lineage = Some(Lineage.clone());
        Sessions::InsertSession(
            &mut Transaction,
            Target,
            Binding.map_or(&Source.WorkspaceId, |B| &B.Identity.FolderId),
            &Snapshot,
            Terms,
            Binding,
        )
        .await?;
        // A branch keeps the settings of its source.
        sqlx::query("INSERT INTO SessionSettings(SessionId,Revision,Body) SELECT ?,Revision,Body FROM SessionSettings WHERE SessionId=?")
            .bind(Target)
            .bind(&Source.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        for ((OriginRun, _), mut Message) in Rows.into_iter().zip(Context) {
            Message.Id = Id();
            DetachArtifacts(&mut Message);
            sqlx::query("INSERT INTO Messages(Id,SessionId,RunId,Body) VALUES(?,?,?,?)")
                .bind(&Message.Id)
                .bind(Target)
                .bind(&OriginRun)
                .bind(Encode(&Message)?)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(SessionBranchReceipt {
            Session: self.Session(Target).await?,
            Lineage,
        })
    }
}

fn DetachArtifacts(Message: &mut Message) {
    for Block in &mut Message.Blocks {
        if Block.Artifact.take().is_some() {
            Block.Kind = "Text".into();
            Block.Text = Some("Historical artifact retained in the source Session.".into());
            // The native response described the blocks before this change.
            Message.Native = None;
        }
        if let Some(Result) = &mut Block.ToolResult {
            Result.Receipt = None;
            Result.Artifacts.clear();
        }
    }
}
