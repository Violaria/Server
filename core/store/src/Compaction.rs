use super::*;
use ArmillaryServerPorts::Compaction::{SourceDigest, SummaryMessage};

pub(crate) async fn Latest(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<Option<(ContextCompaction, i64)>> {
    let Row = sqlx::query("SELECT Body,ThroughOrdinal FROM ContextCompactions WHERE SessionId=? ORDER BY Ordinal DESC LIMIT 1")
        .bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    Row.map(|Row| Ok((Decode(Row.get("Body"))?, Row.get("ThroughOrdinal"))))
        .transpose()
}
/// The history a checkpoint begins with: its summary, then the task memo it
/// kept. The checkpoint never changes, so this prefix stays cacheable.
pub(crate) fn AfterCompaction(Checkpoint: &ContextCompaction) -> Vec<Message> {
    let mut Messages = vec![SummaryMessage(Checkpoint)];
    if let Some(Memo) = &Checkpoint.TaskMemo {
        Messages.push(ArmillaryServerPorts::TaskMemoCommands::Message(
            &Checkpoint.Id,
            Memo,
        ));
    }
    Messages
}
pub(crate) async fn Projection(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<Vec<Message>> {
    let Checkpoint = Latest(Transaction, Session).await?;
    let Through = Checkpoint.as_ref().map_or(0, |(_, Ordinal)| *Ordinal);
    let Rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM Messages WHERE SessionId=? AND Ordinal>? ORDER BY Ordinal",
    )
    .bind(Session)
    .bind(Through)
    .fetch_all(&mut **Transaction)
    .await
    .map_err(Database)?;
    let mut Messages: Vec<_> = Checkpoint
        .iter()
        .flat_map(|(Checkpoint, _)| AfterCompaction(Checkpoint))
        .collect();
    for Body in Rows {
        Messages.push(Decode(&Body)?);
    }
    Ok(Messages)
}
async fn FinishManual(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
) -> Result<()> {
    sqlx::query("UPDATE Runs SET State='Completed',Error=NULL WHERE Id=?")
        .bind(Run)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    EventTransaction(
        Transaction,
        Session,
        Some(Run),
        None,
        "Run.State",
        json!({"RunId":Run,"State":"Completed","Error":null}),
    )
    .await
}

impl StoreJournal {
    pub(crate) async fn ReuseContextCheckpoint(&self, Request: &CompactionReuse) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let Row = sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.RunId).bind(&self.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        let SessionState: &str = Row.get("SessionState");
        if Row.get::<i64, _>("Cancelled") != 0 {
            return Err(Fault::Cancelled());
        }
        if matches!(SessionState, "Paused" | "Pausing") {
            return Err(Fault::New(
                "Compaction.Paused",
                "Session paused before checkpoint reuse",
            ));
        }
        if SessionState != "Active" || Row.get::<&str, _>("State") != "Running" {
            return Err(Fault::New(
                "Compaction.State",
                "Checkpoint reuse requires a running Session",
            ));
        }
        let Snapshot: SessionSnapshot = Decode(Row.get("Snapshot"))?;
        if Snapshot.Recipe.Compaction.is_none() {
            return Err(Fault::New(
                "Compaction.Disabled",
                "Compaction is disabled for the Session",
            ));
        }
        let (Checkpoint, _) = Latest(&mut Transaction, &self.SessionId)
            .await?
            .filter(|(Checkpoint, _)| {
                Checkpoint.Id == Request.CheckpointId
                    && Checkpoint.SourceDigest == Request.SourceDigest
            })
            .ok_or_else(|| {
                Fault::New(
                    "Compaction.Stale",
                    "Selected Session checkpoint or digest has changed",
                )
            })?;
        EventTransaction(
            &mut Transaction,
            &self.SessionId,
            Some(&self.RunId),
            None,
            "Extension.Compaction.Reused",
            json!({
                "CheckpointId":Checkpoint.Id,"SourceDigest":Checkpoint.SourceDigest,
                "ThroughMessageId":Checkpoint.ThroughMessageId,
            }),
        )
        .await?;
        FinishManual(&mut Transaction, &self.SessionId, &self.RunId).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub(crate) async fn CommitContext(
        &self,
        Checkpoint: &ContextCompaction,
        Automatic: Option<&str>,
    ) -> Result<()> {
        ValidateDocument("ContextCompaction", &json!(Checkpoint))
            .map_err(|Error| Fault::New("Compaction.Invalid", Error))?;
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let Row = sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.RunId).bind(&self.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        Owned(&Row, Checkpoint, Automatic, &self.SessionId, &self.RunId)?;
        let mut Attempt = if let Some(Id) = Automatic {
            let Attempt = AutomaticCompaction::Attempt(&mut Transaction, &self.RunId, Id).await?;
            if Attempt.ModelSelectionId != Checkpoint.ModelSelectionId
                || Attempt.State != "Started"
                || Attempt.SourceDigest != Checkpoint.SourceDigest
                || Checkpoint.SummaryOutputTokens > Attempt.ReservedOutputTokens
            {
                return Err(Fault::New(
                    "Compaction.Attempt",
                    "Checkpoint does not match its reserved sampling",
                ));
            }
            Some(Attempt)
        } else {
            None
        };
        let Prior = Latest(&mut Transaction, &self.SessionId).await?;
        let Source = Projection(&mut Transaction, &self.SessionId).await?;
        if Checkpoint.SourceDigest != SourceDigest(&Source)
            || Checkpoint.ParentId.as_deref()
                != Prior
                    .as_ref()
                    .map(|(PriorCheckpoint, _)| PriorCheckpoint.Id.as_str())
        {
            return Err(Fault::New(
                "Compaction.Stale",
                "Context changed before compaction commit",
            ));
        }
        let Index = Source
            .iter()
            .position(|Message| Message.Id == Checkpoint.ThroughMessageId)
            .ok_or_else(|| {
                Fault::New(
                    "Compaction.Boundary",
                    "Compaction boundary is not in the current projection",
                )
            })?;
        if Checkpoint.SummarizedMessages != Index as u64 + 1
            || Checkpoint.RetainedMessages != (Source.len() - Index - 1) as u64
        {
            return Err(Fault::New(
                "Compaction.Boundary",
                "Compaction counts disagree with its boundary",
            ));
        }
        let Original: SessionSnapshot = Decode(Row.get("Snapshot"))?;
        let Frozen = SelectedSnapshot(
            &mut Transaction,
            &Original,
            &self.SessionId,
            &self.RunId,
            Checkpoint.ModelSelectionId.as_deref(),
        )
        .await?;
        if Checkpoint.ModelSelectionId.is_some() {
            for Measurement in [&Checkpoint.Before, &Checkpoint.After] {
                if Measurement.Binding
                    != ArmillaryServerPorts::Gateway::Snapshot::Version(
                        &Frozen.Binding.Id,
                        Frozen.Binding.Revision,
                    )
                    || Measurement.ConfiguredContextTokens != Frozen.Binding.ContextTokens
                {
                    return Err(Fault::New(
                        "Compaction.Selection",
                        "Measurement differs from selected model",
                    ));
                }
            }
        }
        let Summarizer = match Checkpoint.SummarySelectionId.as_deref() {
            Some(Selection) => {
                SelectedSnapshot(
                    &mut Transaction,
                    &Original,
                    &self.SessionId,
                    &self.RunId,
                    Some(Selection),
                )
                .await?
            }
            None => Frozen.clone(),
        };
        ArmillaryServerPorts::ChunkedCompaction::ValidateEvidence(
            &Summarizer,
            Checkpoint,
            &Source[..=Index],
        )?;
        let Rows = sqlx::query(
            "SELECT Ordinal,Body FROM Messages WHERE SessionId=? AND Ordinal>? ORDER BY Ordinal",
        )
        .bind(&self.SessionId)
        .bind(Prior.as_ref().map_or(0, |(_, Ordinal)| *Ordinal))
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
        let mut Boundary = None;
        for Row in Rows {
            let Message: Message = Decode(Row.get("Body"))?;
            if Message.Id == Checkpoint.ThroughMessageId {
                Boundary = Some(Row.get::<i64, _>("Ordinal"));
                break;
            }
        }
        let Boundary = Boundary.ok_or_else(|| {
            Fault::New(
                "Compaction.Boundary",
                "Compaction must cover new original history",
            )
        })?;
        let Usage = sqlx::query("SELECT coalesce(sum(OutputTokens),0) AS Used,coalesce(sum(CASE WHEN OutputTokens IS NULL THEN 1 ELSE 0 END),0) AS Unknown FROM BudgetSamples WHERE Owner=? AND Kind='Summary'")
            .bind(format!("run:{}",self.RunId)).fetch_one(&mut **Transaction).await.map_err(Database)?;
        // Automatic Runs may have several summary scopes. Each scope is checked
        // below; a manual checkpoint must cover its own confirmed sampling only.
        if Automatic.is_none()
            && (Usage.get::<i64, _>("Used") as u64 != Checkpoint.SummaryOutputTokens
                || Usage.get::<i64, _>("Unknown") != 0)
        {
            return Err(Fault::New(
                "Compaction.Usage",
                "Checkpoint has no matching confirmed summary usage",
            ));
        }
        // The checkpoint keeps the task memo as the model sees it now.
        let mut Checkpoint = Checkpoint.clone();
        Checkpoint.TaskMemo = crate::StoredTaskMemos::Latest(&mut Transaction, &self.SessionId)
            .await?
            .map(|Memo| ArmillaryServerPorts::TaskMemoCommands::ModelCopy(&Memo));
        let Checkpoint = &Checkpoint;
        sqlx::query("INSERT INTO ContextCompactions(Id,SessionId,RunId,ThroughOrdinal,Body) VALUES(?,?,?,?,?)")
            .bind(&Checkpoint.Id).bind(&self.SessionId).bind(&self.RunId).bind(Boundary).bind(Encode(Checkpoint)?).execute(&mut **Transaction).await.map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            &self.SessionId,
            Some(&self.RunId),
            None,
            "Extension.Compaction.Committed",
            json!(Checkpoint),
        )
        .await?;
        sqlx::query("UPDATE AutomaticCompactionState SET ConsecutiveFailures=0 WHERE SessionId=?")
            .bind(&self.SessionId)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        if let Some(Attempt) = Attempt.as_mut() {
            let Account = format!("summary:{}", Attempt.Id);
            let Cost = crate::Budgets::State(&mut Transaction, &Account).await?;
            if Cost.OwnTokens != Checkpoint.SummaryOutputTokens || Cost.ReservedTokens != 0 {
                return Err(Fault::New(
                    "Compaction.Usage",
                    "Summary checkpoint disagrees with confirmed sampling",
                ));
            }
            crate::Budgets::Close(&mut Transaction, &Account).await?;
            Attempt.State = "Committed".into();
            Attempt.ChargedOutputTokens = Checkpoint.SummaryOutputTokens;
            AutomaticCompaction::Save(&mut Transaction, Attempt).await?;
        } else {
            FinishManual(&mut Transaction, &self.SessionId, &self.RunId).await?;
        }
        crate::SummaryJournal::Finish(&mut Transaction, &self.RunId, Checkpoint).await?;
        AutomaticCompaction::EmitStatus(&mut Transaction, &self.SessionId, &self.RunId).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

/// Resolve only a proven frozen turn choice; no configuration or health reselection.
pub(crate) async fn SelectedSnapshot(
    Transaction: &mut Transaction<'_, Sqlite>,
    Original: &SessionSnapshot,
    Session: &str,
    Run: &str,
    SelectionId: Option<&str>,
) -> Result<SessionSnapshot> {
    let mut Frozen = Original.clone();
    let Invalid = || {
        Fault::New(
            "Compaction.Selection",
            "Compaction does not own its accepted model selection",
        )
    };
    let Primary = ArmillaryServerPorts::Gateway::Selection::RouteFor(Original);
    // A summary sampling selects on the frozen summary Route instead.
    if Primary.is_some() || (SelectionId.is_some() && Original.SummaryRoute.is_some()) {
        let Selection =
            GatewayAccounting::Selection::Load(Transaction, SelectionId.ok_or_else(Invalid)?)
                .await?;
        let Route = [Primary, Original.SummaryRoute.as_ref()]
            .into_iter()
            .flatten()
            .find(|Route| Selection.Intent.Route == **Route)
            .ok_or_else(Invalid)?;
        if !matches!(&Selection.Intent.Owner,GatewayCallOwner::Run(Owner) if Owner.SessionId==Session && Owner.RunId==Run)
        {
            return Err(Invalid());
        }
        let Choice = Selection.Choice.as_ref().ok_or_else(Invalid)?;
        let Target = Route
            .Targets
            .iter()
            .find(|Target| {
                ArmillaryServerPorts::Gateway::Snapshot::TargetIdentity(Target) == Choice.Target
            })
            .ok_or_else(Invalid)?;
        let GatewayFrozenTarget::Model(Target) = Target else {
            return Err(Invalid());
        };
        Frozen.Binding = Target.Model.Binding.clone();
        Frozen.Instance = Target.Model.Instance.clone();
    } else if SelectionId.is_some() {
        return Err(Invalid());
    }
    Ok(Frozen)
}

/// Checks that the running Session still owns the checkpoint and that its
/// origin matches the operation that commits it.
fn Owned(
    Row: &sqlx::sqlite::SqliteRow,
    Checkpoint: &ContextCompaction,
    Automatic: Option<&str>,
    SessionId: &str,
    RunId: &str,
) -> Result<()> {
    if matches!(Row.get::<&str, _>("SessionState"), "Paused" | "Pausing")
        && Row.get::<i64, _>("Cancelled") == 0
    {
        return Err(Fault::New(
            "Compaction.Paused",
            "Session paused before checkpoint commit",
        ));
    }
    if Row.get::<i64, _>("Cancelled") != 0 || Row.get::<String, _>("SessionState") != "Active" {
        return Err(Fault::Cancelled());
    }
    if Row.get::<String, _>("State") != "Running"
        || Checkpoint.SessionId != SessionId
        || Checkpoint.RunId != RunId
    {
        return Err(Fault::New(
            "Compaction.State",
            "Compaction does not own the running Session",
        ));
    }
    if !matches!(
        (Automatic, Checkpoint.Trigger.as_deref()),
        (Some(_), Some("Automatic")) | (None, None | Some("Idle"))
    ) {
        return Err(Fault::New(
            "Compaction.State",
            "Checkpoint origin differs from operation",
        ));
    }
    Ok(())
}
