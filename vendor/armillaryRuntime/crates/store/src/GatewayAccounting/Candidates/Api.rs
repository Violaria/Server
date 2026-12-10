use super::*;

fn missing() -> Fault {
    Fault::new(
        "model.selectionNotFound",
        "Candidate result does not exist in this Session",
    )
}
fn summary(row: &SqliteRow) -> Result<ModelSelectionSummary> {
    let saved: CandidateSelection = decode(row.get("SelectionBody"))?;
    Ok(ModelSelectionSummary {
        sequence: row.get::<i64, _>("Sequence") as u64,
        attemptId: saved.attemptId,
        resultId: saved.resultId,
        resultDigest: saved.resultDigest,
        policy: saved.policy,
        candidateId: saved.candidateId,
        owner: decode(row.get("Owner"))?,
    })
}
async fn scoped(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    attempt: &str,
) -> Result<ModelSelectionSummary> {
    let row = sqlx::query("SELECT a.Sequence,s.Body AS SelectionBody,json_extract(c.Body,'$.spec.intent.owner') AS Owner FROM ModelCandidateSelections s JOIN GatewayAttempts a ON a.Id=s.AttemptId JOIN GatewayCalls c ON c.Id=a.CallId WHERE s.AttemptId=? AND json_extract(c.Body,'$.spec.intent.owner.sessionId')=?")
        .bind(attempt).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(missing)?;
    summary(&row)
}

/// Resolve a live worker from storage, never from the public decision body.
async fn currentAuthority(
    transaction: &mut Transaction<'_, Sqlite>,
    owner: &GatewayCallOwner,
) -> Result<DispatchAuthority> {
    let fence = match owner {
        GatewayCallOwner::Run(_) => None,
        GatewayCallOwner::Agent(owner) => Some(GatewayExecutionFence {
            kind: "agent".into(),
            epoch: sqlx::query_scalar::<_, i64>(
                "SELECT Epoch FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=?",
            )
            .bind(&owner.executionId)
            .bind(&owner.agentId)
            .bind(&owner.sessionId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(missing)? as u64,
        }),
        GatewayCallOwner::Workflow(owner) => Some(GatewayExecutionFence {
            kind: "workflow".into(),
            epoch: sqlx::query_scalar::<_, i64>(
                "SELECT Attempt FROM WorkflowSteps WHERE JobId=? AND StepPath=?",
            )
            .bind(&owner.jobId)
            .bind(&owner.stepId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(missing)? as u64,
        }),
        _ => return Err(missing()),
    };
    Ok(DispatchAuthority {
        owner: owner.clone(),
        fence,
    })
}

impl Store {
    pub async fn modelCandidateSelections(
        &self,
        session: &str,
        after: u64,
    ) -> Result<ModelSelectionPage> {
        if after > ArmillaryCore::Limits::EXACT_INTEGER {
            return Err(Fault::new("request.invalid", "Invalid selection cursor"));
        }
        self.session(session).await?;
        let rows = sqlx::query("SELECT a.Sequence,s.Body AS SelectionBody,json_extract(c.Body,'$.spec.intent.owner') AS Owner FROM ModelCandidateSelections s JOIN GatewayAttempts a ON a.Id=s.AttemptId JOIN GatewayCalls c ON c.Id=a.CallId WHERE a.Sequence>? AND json_extract(c.Body,'$.spec.intent.owner.sessionId')=? ORDER BY a.Sequence LIMIT 33")
            .bind(after as i64).bind(session).fetch_all(&self.pool).await.map_err(database)?;
        let more = rows.len() > 32;
        let items = rows
            .iter()
            .take(32)
            .map(summary)
            .collect::<Result<Vec<_>>>()?;
        let nextSequence = more.then(|| items.last().expect("bounded page").sequence);
        Ok(ModelSelectionPage {
            items,
            nextSequence,
        })
    }

    pub async fn modelCandidateDetail(
        &self,
        session: &str,
        attempt: &str,
    ) -> Result<ModelSelectionDetail> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let selection = scoped(&mut transaction, session, attempt).await?;
        let outcome = receipt(&mut transaction, attempt).await?;
        let ModelInferenceResult::Candidates(result) = outcome.result else {
            unreachable!()
        };
        Ok(ModelSelectionDetail {
            selection,
            outputTokens: outcome.outputTokens,
            candidates: result
                .candidates
                .into_iter()
                .map(|candidate| ModelCandidatePreview {
                    id: candidate.id,
                    index: candidate.index,
                    blocks: candidate.message.blocks,
                })
                .collect(),
        })
    }

    pub async fn decideModelCandidate(
        &self,
        session: &str,
        attempt: &str,
        decision: &ModelCandidateDecision,
    ) -> Result<ModelSelectionSummary> {
        ValidateDocument("ModelCandidateDecision", &json!(decision))
            .map_err(|_| Fault::new("request.invalid", "Invalid candidate decision"))?;
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let mut view = scoped(&mut transaction, session, attempt).await?;
        if view.resultDigest != decision.resultDigest
            || view
                .candidateId
                .as_ref()
                .is_some_and(|id| id != &decision.candidateId)
        {
            return Err(conflict());
        }
        // A confirmed repeat is read-only, including after completion or restart.
        if view.candidateId.is_some() {
            return Ok(view);
        }
        if !matches!(view.policy, ModelCandidateSelection::Manual(_)) {
            return Err(Fault::new(
                "model.selectionPolicyConflict",
                "Only a manual policy accepts operator selection",
            ));
        }
        let authority = currentAuthority(&mut transaction, &view.owner).await?;
        authorize(&mut transaction, attempt, &authority).await?;
        if let GatewayCallOwner::Run(owner) = &view.owner {
            let account =
                crate::Budgets::runAccount(&mut transaction, session, &owner.runId).await?;
            crate::Budgets::state(&mut transaction, &account)
                .await?
                .deadline()?;
        }
        let mut saved = load(&mut transaction, attempt).await?.ok_or_else(missing)?;
        saved.candidateId = Some(decision.candidateId.clone());
        saved.output(&receipt(&mut transaction, attempt).await?)?;
        sqlx::query("UPDATE ModelCandidateSelections SET Body=? WHERE AttemptId=?")
            .bind(bounded(
                &saved,
                crate::Limits::GATEWAY_CANDIDATE_SELECTION_BYTES,
            )?)
            .bind(attempt)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        notice(&mut transaction, &view.owner, "extension.model.candidateSelected", json!({
            "owner":view.owner,"attemptId":attempt,"resultId":saved.resultId,"resultDigest":saved.resultDigest,"candidateId":decision.candidateId
        })).await?;
        view.candidateId = Some(decision.candidateId.clone());
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }
}
