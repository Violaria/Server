use super::*;

fn Missing() -> Fault {
    Fault::New(
        "Model.SelectionNotFound",
        "Candidate result does not exist in this Session",
    )
}
fn Summary(Row: &SqliteRow) -> Result<ModelSelectionSummary> {
    let Saved: CandidateSelection = Decode(Row.get("SelectionBody"))?;
    Ok(ModelSelectionSummary {
        Sequence: Row.get::<i64, _>("Sequence") as u64,
        AttemptId: Saved.AttemptId,
        ResultId: Saved.ResultId,
        ResultDigest: Saved.ResultDigest,
        Policy: Saved.Policy,
        CandidateId: Saved.CandidateId,
        Owner: Decode(Row.get("Owner"))?,
    })
}
async fn Scoped(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Attempt: &str,
) -> Result<ModelSelectionSummary> {
    let Row = sqlx::query("SELECT a.Sequence,s.Body AS SelectionBody,json_extract(c.Body,'$.Spec.Intent.Owner') AS Owner FROM ModelCandidateSelections s JOIN GatewayAttempts a ON a.Id=s.AttemptId JOIN GatewayCalls c ON c.Id=a.CallId WHERE s.AttemptId=? AND json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=?")
        .bind(Attempt).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(Missing)?;
    Summary(&Row)
}

/// Resolve a live worker from storage, never from the public decision body.
async fn CurrentAuthority(
    Transaction: &mut Transaction<'_, Sqlite>,
    Owner: &GatewayCallOwner,
) -> Result<DispatchAuthority> {
    let Fence = match Owner {
        GatewayCallOwner::Run(_) => None,
        GatewayCallOwner::Agent(Owner) => Some(GatewayExecutionFence {
            Kind: "Agent".into(),
            Epoch: sqlx::query_scalar::<_, i64>(
                "SELECT Epoch FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=?",
            )
            .bind(&Owner.ExecutionId)
            .bind(&Owner.AgentId)
            .bind(&Owner.SessionId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(Missing)? as u64,
        }),
        GatewayCallOwner::Workflow(Owner) => Some(GatewayExecutionFence {
            Kind: "Workflow".into(),
            Epoch: sqlx::query_scalar::<_, i64>(
                "SELECT Attempt FROM WorkflowSteps WHERE JobId=? AND StepPath=?",
            )
            .bind(&Owner.JobId)
            .bind(&Owner.StepId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(Missing)? as u64,
        }),
        _ => return Err(Missing()),
    };
    Ok(DispatchAuthority {
        Owner: Owner.clone(),
        Fence,
    })
}

impl Store {
    pub async fn ModelCandidateSelections(
        &self,
        Session: &str,
        After: u64,
    ) -> Result<ModelSelectionPage> {
        if After > ArmillaryServerPorts::Limits::ExactInteger {
            return Err(Fault::New("Request.Invalid", "Invalid selection cursor"));
        }
        self.Session(Session).await?;
        let Rows = sqlx::query("SELECT a.Sequence,s.Body AS SelectionBody,json_extract(c.Body,'$.Spec.Intent.Owner') AS Owner FROM ModelCandidateSelections s JOIN GatewayAttempts a ON a.Id=s.AttemptId JOIN GatewayCalls c ON c.Id=a.CallId WHERE a.Sequence>? AND json_extract(c.Body,'$.Spec.Intent.Owner.SessionId')=? ORDER BY a.Sequence LIMIT 33")
            .bind(After as i64).bind(Session).fetch_all(&self.Pool).await.map_err(Database)?;
        let More = Rows.len() > 32;
        let Items = Rows
            .iter()
            .take(32)
            .map(Summary)
            .collect::<Result<Vec<_>>>()?;
        let NextSequence = More.then(|| Items.last().expect("bounded page").Sequence);
        Ok(ModelSelectionPage {
            Items,
            NextSequence,
        })
    }

    pub async fn ModelCandidateDetail(
        &self,
        Session: &str,
        Attempt: &str,
    ) -> Result<ModelSelectionDetail> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Selection = Scoped(&mut Transaction, Session, Attempt).await?;
        let Outcome = Receipt(&mut Transaction, Attempt).await?;
        let ModelInferenceResult::Candidates(Result) = Outcome.Result else {
            unreachable!()
        };
        Ok(ModelSelectionDetail {
            Selection,
            OutputTokens: Outcome.OutputTokens,
            Candidates: Result
                .Candidates
                .into_iter()
                .map(|Candidate| ModelCandidatePreview {
                    Id: Candidate.Id,
                    Index: Candidate.Index,
                    Blocks: Candidate.Message.Blocks,
                })
                .collect(),
        })
    }

    pub async fn DecideModelCandidate(
        &self,
        Session: &str,
        Attempt: &str,
        Decision: &ModelCandidateDecision,
    ) -> Result<ModelSelectionSummary> {
        ValidateDocument("ModelCandidateDecision", &json!(Decision))
            .map_err(|_| Fault::New("Request.Invalid", "Invalid candidate decision"))?;
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let mut View = Scoped(&mut Transaction, Session, Attempt).await?;
        if View.ResultDigest != Decision.ResultDigest
            || View
                .CandidateId
                .as_ref()
                .is_some_and(|Id| Id != &Decision.CandidateId)
        {
            return Err(Conflict());
        }
        // A confirmed repeat is read-only, including after completion or restart.
        if View.CandidateId.is_some() {
            return Ok(View);
        }
        if !matches!(View.Policy, ModelCandidateSelection::Manual(_)) {
            return Err(Fault::New(
                "Model.SelectionPolicyConflict",
                "Only a manual policy accepts operator selection",
            ));
        }
        let Authority = CurrentAuthority(&mut Transaction, &View.Owner).await?;
        Authorize(&mut Transaction, Attempt, &Authority).await?;
        if let GatewayCallOwner::Run(Owner) = &View.Owner {
            let Account =
                crate::Budgets::RunAccount(&mut Transaction, Session, &Owner.RunId).await?;
            crate::Budgets::State(&mut Transaction, &Account)
                .await?
                .Deadline()?;
        }
        let mut Saved = Load(&mut Transaction, Attempt).await?.ok_or_else(Missing)?;
        Saved.CandidateId = Some(Decision.CandidateId.clone());
        Saved.Output(&Receipt(&mut Transaction, Attempt).await?)?;
        sqlx::query("UPDATE ModelCandidateSelections SET Body=? WHERE AttemptId=?")
            .bind(Bounded(
                &Saved,
                crate::Limits::GatewayCandidateSelectionBytes,
            )?)
            .bind(Attempt)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Notice(&mut Transaction, &View.Owner, "Extension.Model.CandidateSelected", json!({
            "Owner":View.Owner,"AttemptId":Attempt,"ResultId":Saved.ResultId,"ResultDigest":Saved.ResultDigest,"CandidateId":Decision.CandidateId
        })).await?;
        View.CandidateId = Some(Decision.CandidateId.clone());
        Transaction.Commit().await.map_err(Database)?;
        Ok(View)
    }
}
