use super::*;

const CONTEXT_BYTES: i64 = 262144;
const CONTEXT_MESSAGES: i64 = 512;

fn invalid(message: &str) -> Fault {
    Fault::new("request.invalid", message)
}

fn matchBranch(
    lineage: Option<SessionLineage>,
    parent: &str,
    request: &SessionBranchRequest,
) -> Result<SessionLineage> {
    lineage
        .filter(|value| {
            value.parentSessionId == parent && value.throughMessageId == request.throughMessageId
        })
        .ok_or_else(|| {
            Fault::new(
                "idempotency.conflict",
                "The branch key already selects another boundary",
            )
        })
}

impl Store {
    pub async fn existingBranch(
        &self,
        target: &str,
        parent: &str,
        request: &SessionBranchRequest,
    ) -> Result<Option<SessionBranchReceipt>> {
        let existing: Option<String> =
            sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
                .bind(target)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        let snapshot: SessionSnapshot = decode(&existing)?;
        let lineage = matchBranch(snapshot.lineage, parent, request)?;
        Ok(Some(SessionBranchReceipt {
            session: self.session(target).await?,
            lineage,
        }))
    }

    pub async fn createBranch(
        &self,
        target: &str,
        source: &SessionView,
        request: &SessionBranchRequest,
        mut snapshot: SessionSnapshot,
        terms: &Sessions::SessionTerms,
    ) -> Result<SessionBranchReceipt> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let existing: Option<String> =
            sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
                .bind(target)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if let Some(existing) = existing {
            let snapshot: SessionSnapshot = decode(&existing)?;
            let lineage = matchBranch(snapshot.lineage, &source.id, request)?;
            transaction.commit().await.map_err(database)?;
            return Ok(SessionBranchReceipt {
                session: self.session(target).await?,
                lineage,
            });
        }

        let through: i64 =
            sqlx::query_scalar("SELECT Ordinal FROM Messages WHERE SessionId=? AND Id=?")
                .bind(&source.id)
                .bind(&request.throughMessageId)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
                .ok_or_else(|| invalid("The branch boundary is not in the source Session"))?;
        let (count, bytes): (i64, i64) = sqlx::query_as(
            "SELECT count(*), coalesce(sum(Bytes),0) FROM (
                SELECT length(cast(Body AS BLOB)) AS Bytes FROM Messages
                WHERE SessionId=? AND Ordinal<=? ORDER BY Ordinal LIMIT ?
            )",
        )
        .bind(&source.id)
        .bind(through)
        .bind(CONTEXT_MESSAGES + 1)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if count > CONTEXT_MESSAGES || bytes > CONTEXT_BYTES {
            return Err(Fault::new(
                "request.tooLarge",
                "The selected branch history exceeds its limit",
            ));
        }
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT RunId,Body FROM Messages WHERE SessionId=? AND Ordinal<=? ORDER BY Ordinal",
        )
        .bind(&source.id)
        .bind(through)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        let originals: Vec<Message> = rows
            .iter()
            .map(|(_, body)| decode(body))
            .collect::<Result<_>>()?;
        let mut context = ArmillaryCore::Agents::forkContext(&originals, CONTEXT_BYTES as u64)?;
        if context.len() != originals.len() {
            return Err(invalid("The branch boundary ends inside a tool call round"));
        }
        ArmillaryCore::Agents::scopeForkSkills(&mut context, &snapshot);
        let lineage = SessionLineage {
            parentSessionId: source.id.clone(),
            throughMessageId: request.throughMessageId.clone(),
            messageCount: context.len() as u64,
            sourceSha256: ArmillaryCore::Compaction::sourceDigest(&originals),
        };
        snapshot.lineage = Some(lineage.clone());
        Sessions::insertSession(
            &mut transaction,
            target,
            &source.workspaceId,
            &snapshot,
            terms,
        )
        .await?;
        // A branch keeps the settings of its source.
        sqlx::query("INSERT INTO SessionSettings(SessionId,Revision,Body) SELECT ?,Revision,Body FROM SessionSettings WHERE SessionId=?")
            .bind(target)
            .bind(&source.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        for ((originRun, _), mut message) in rows.into_iter().zip(context) {
            message.id = id();
            detachArtifacts(&mut message);
            sqlx::query("INSERT INTO Messages(Id,SessionId,RunId,Body) VALUES(?,?,?,?)")
                .bind(&message.id)
                .bind(target)
                .bind(&originRun)
                .bind(encode(&message)?)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(SessionBranchReceipt {
            session: self.session(target).await?,
            lineage,
        })
    }
}

fn detachArtifacts(message: &mut Message) {
    for block in &mut message.blocks {
        if block.artifact.take().is_some() {
            block.kind = "text".into();
            block.text = Some("Historical artifact retained in the source Session.".into());
            // The native response described the blocks before this change.
            message.native = None;
        }
        if let Some(result) = &mut block.toolResult {
            result.receipt = None;
            result.artifacts.clear();
        }
    }
}
