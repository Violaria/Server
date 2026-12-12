//! Execution identity and one retained interaction. Neither transaction dispatches effects.
use super::*;
use serde::Serialize;

fn Bounded<T: Serialize>(Name: &str, Value: &T, Limit: u64) -> Result<String> {
    let Encoded = Encode(Value)?;
    if Encoded.len() > Limit as usize {
        return Err(Fault::New(
            "Job.BindingLimit",
            "Job checkpoint exceeds its limit",
        ));
    }
    ValidateDocument(Name, &serde_json::from_str(&Encoded).map_err(Database)?)
        .map_err(|Error| Fault::New("Job.Binding", Error))?;
    Ok(Encoded)
}

fn AdmitsInput(Job: &SqliteRow) -> bool {
    Job.get::<String, _>("State") == "Running"
        && Job.get::<i64, _>("CancelRequested") == 0
        && Job.get::<String, _>("OwnerState") == "Active"
        && !matches!(
            Job.get::<String, _>("ParentState").as_str(),
            "Failed" | "Cancelled"
        )
}

fn InteractionReceipt(Encoded: &str) -> Result<JobInteractionReceipt> {
    if Encoded.len() > LimitJobObservationBytes as usize {
        return Err(Fault::New(
            "Job.BindingLimit",
            "Stored receipt exceeds its limit",
        ));
    }
    let Value: Value = Decode(Encoded)?;
    ValidateDocument("JobInteractionReceipt", &Value)
        .map_err(|Error| Fault::New("Job.Binding", Error))?;
    serde_json::from_value(Value).map_err(Database)
}

impl Store {
    pub async fn BindJob(&self, Session: &str, Id: &str, Binding: &JobBinding) -> Result<()> {
        let Encoded = Bounded("JobBinding", Binding, LimitJobBindingBytes)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query("SELECT Preview FROM Jobs WHERE SessionId=? AND Id=? AND State='Running' AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State='Active') AND EXISTS(SELECT 1 FROM Runs WHERE Id=Jobs.RunId AND State IN ('Running','AwaitingPermission','Completed'))")
            .bind(Session).bind(Id).fetch_optional(&mut **Transaction).await.map_err(Database)?
            .ok_or_else(|| Fault::New("Job.BindingConflict", "Only a running Job can bind its first execution"))?;
        let Preview: JobToolPreview = Decode(Row.get("Preview"))?;
        let Now = MemoryFederation::NowMs();
        if Binding.ExecutorDigest != Preview.Job.ExecutorDigest
            || Binding.ExpiresAt <= Now
            || Binding.ExpiresAt > Now + Preview.Job.TimeoutSeconds * 1000
        {
            return Err(Fault::New(
                "Job.BindingConflict",
                "Binding does not match the approved executor",
            ));
        }
        let Inserted = sqlx::query(
            "INSERT INTO JobBindings(JobId,Binding) VALUES(?,?) ON CONFLICT DO NOTHING",
        )
        .bind(Id)
        .bind(Encoded)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?
        .rows_affected();
        if Inserted != 1 {
            return Err(Fault::New(
                "Job.BindingConflict",
                "An execution is already bound",
            ));
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }

    pub async fn JobBinding(&self, Session: &str, Id: &str) -> Result<Option<JobBinding>> {
        self.Job(Session, Id).await?;
        let Encoded: Option<String> =
            sqlx::query_scalar("SELECT Binding FROM JobBindings WHERE JobId=?")
                .bind(Id)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        Encoded
            .map(|Encoded| {
                if Encoded.len() > LimitJobBindingBytes as usize {
                    return Err(Fault::New(
                        "Job.BindingLimit",
                        "Stored binding exceeds its limit",
                    ));
                }
                let Value: Value = Decode(&Encoded)?;
                ValidateDocument("JobBinding", &Value)
                    .map_err(|Error| Fault::New("Job.Binding", Error))?;
                serde_json::from_value(Value).map_err(Database)
            })
            .transpose()
    }

    pub async fn BoundJobs(&self) -> Result<Vec<JobSummary>> {
        let Rows = sqlx::query("SELECT Jobs.* FROM Jobs JOIN JobBindings ON JobBindings.JobId=Jobs.Id WHERE State='ReconcileRequired' ORDER BY Ordinal")
            .fetch_all(&self.Pool).await.map_err(Database)?;
        Rows.iter().map(Jobs::Summary).collect()
    }

    pub async fn AdoptJob(&self, Session: &str, Id: &str) -> Result<JobView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Updated = sqlx::query("UPDATE Jobs SET State='Running',Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND State='ReconcileRequired' AND EXISTS(SELECT 1 FROM JobBindings WHERE JobId=Jobs.Id) AND EXISTS(SELECT 1 FROM JobExecutionPermits WHERE JobId=Jobs.Id)")
            .bind(Id).bind(Session).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Updated != 1 {
            return Err(Fault::New("Job.Adoption", "Job cannot be adopted"));
        }
        let View = Jobs::StateEvent(&mut Transaction, Id).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(View)
    }

    /// Reserve before sending. Exact pending retries may recover the executor's retained receipt.
    pub async fn BeginJobInteraction(
        &self,
        Session: &str,
        Actor: &str,
        Preview: &JobInteractionToolPreview,
    ) -> Result<Option<JobInteractionReceipt>> {
        ArmillaryServerPorts::ValidatePreview(&ToolPreview::JobInteraction(Preview.clone()))?;
        let Encoded = Bounded(
            "JobInteractionToolPreview",
            Preview,
            LimitJobInteractionBytes,
        )?;
        let Plan = &Preview.JobInteraction;
        let Sequence: i64 = Plan
            .Request
            .Sequence
            .parse()
            .map_err(|_| Fault::New("Job.InteractionConflict", "Invalid sequence"))?;
        if Sequence > LimitJobInteractions as i64 {
            return Err(Fault::New(
                "Job.InteractionConflict",
                "Job interaction limit reached",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Job = sqlx::query("SELECT Jobs.State,Jobs.CancelRequested,JobBindings.Binding,Sessions.State AS OwnerState,Runs.State AS ParentState FROM Jobs JOIN JobBindings ON JobBindings.JobId=Jobs.Id JOIN Sessions ON Sessions.Id=Jobs.SessionId JOIN Runs ON Runs.Id=Jobs.RunId WHERE Jobs.Id=? AND Jobs.SessionId=?")
            .bind(&Plan.JobId).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?
            .ok_or_else(|| Fault::New("Job.BindingMissing", "Job has no execution binding"))?;
        let Binding: Value = Decode(Job.get("Binding"))?;
        ValidateDocument("JobBinding", &Binding)
            .map_err(|Error| Fault::New("Job.Binding", Error))?;
        if Digest(&ArmillaryServerPorts::StableJson::ToVec(&Binding).map_err(Database)?)
            != Plan.BindingDigest
        {
            return Err(Fault::New(
                "Job.BindingConflict",
                "Execution changed since preparation",
            ));
        }
        let Previous = sqlx::query("SELECT * FROM JobInteractions WHERE JobId=?")
            .bind(&Plan.JobId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Last = if let Some(Previous) = &Previous {
            let Last: i64 = Previous.get("Sequence");
            if Last == Sequence {
                if Previous.get::<String, _>("Actor") != Actor
                    || Previous.get::<String, _>("Preview") != Encoded
                {
                    return Err(Fault::New(
                        "Job.InteractionConflict",
                        "Sequence belongs to another intent",
                    ));
                }
                if let Some(Value) = Previous.get::<Option<String>, _>("Receipt") {
                    let Receipt = InteractionReceipt(&Value)?;
                    if Receipt.Preview != ToolPreview::JobInteraction(Preview.clone()) {
                        return Err(Fault::New(
                            "Job.InteractionConflict",
                            "Stored receipt names another intent",
                        ));
                    }
                    return Ok(Some(Receipt));
                }
                if !AdmitsInput(&Job) {
                    return Err(Fault::New(
                        "Job.InteractionPending",
                        "Stopped owner cannot retry an unresolved input",
                    ));
                }
                return Ok(None);
            }
            if Previous.get::<Option<String>, _>("Receipt").is_none() {
                return Err(Fault::New(
                    "Job.InteractionPending",
                    "Previous input has no durable receipt",
                ));
            }
            Last
        } else {
            0
        };
        if Sequence != Last + 1 || !AdmitsInput(&Job) {
            return Err(Fault::New(
                "Job.InteractionConflict",
                "Job state or sequence does not admit input",
            ));
        }
        sqlx::query("INSERT INTO JobInteractions(JobId,Sequence,Actor,Preview,DirectActor) VALUES(?,?,?,?,?) ON CONFLICT(JobId) DO UPDATE SET Sequence=excluded.Sequence,Actor=excluded.Actor,Preview=excluded.Preview,DirectActor=excluded.DirectActor,Receipt=NULL")
            .bind(&Plan.JobId).bind(Sequence).bind(Actor).bind(Encoded).bind(CommandActor().as_ref().map(Encode).transpose()?).execute(&mut **Transaction).await.map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            None,
            None,
            "Extension.Job.InteractionRequested",
            json!({"JobId":Plan.JobId,"Sequence":Plan.Request.Sequence}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(None)
    }

    pub async fn FinishJobInteraction(
        &self,
        Actor: &str,
        Receipt: &JobInteractionReceipt,
        Origin: Option<(&ArmillaryServerPorts::SessionContext, &ToolCall)>,
    ) -> Result<()> {
        let Encoded = Bounded("JobInteractionReceipt", Receipt, LimitJobObservationBytes)?;
        let ToolPreview::JobInteraction(Preview) = &Receipt.Preview else {
            return Err(Fault::New(
                "Job.InteractionConflict",
                "Expected an interaction receipt",
            ));
        };
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Updated = sqlx::query("UPDATE JobInteractions SET Receipt=? WHERE JobId=? AND Actor=? AND Preview=? AND (Receipt IS NULL OR Receipt=?)")
            .bind(&Encoded).bind(&Preview.JobInteraction.JobId).bind(Actor).bind(Encode(Preview)?).bind(&Encoded)
            .execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Updated != 1 {
            return Err(Fault::New(
                "Job.InteractionConflict",
                "Interaction receipt does not match the retained intent",
            ));
        }
        if let Some((Context, Call)) = Origin {
            let Session: String = sqlx::query_scalar("SELECT SessionId FROM Jobs WHERE Id=?")
                .bind(&Preview.JobInteraction.JobId)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
            if Session != Context.SessionId {
                return Err(Fault::New(
                    "Job.InteractionConflict",
                    "Tool result belongs to another Session",
                ));
            }
            SaveResultTransaction(
                &mut Transaction,
                &Context.SessionId,
                &Context.RunId,
                &ArmillaryServerPorts::JobInteractionResult(Call, Receipt.clone()),
            )
            .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn StoredReceiptRejectsUnknownFieldsBeforeTypedDecode() {
        let Value = json!({"Preview":{"Kind":"JobInteraction","Digest":"a".repeat(64),"JobInteraction":{"JobId":"Job","BindingDigest":"b".repeat(64),"Request":{"Sequence":"1","Operation":{"Kind":"Input","Data":"YQ=="}}}},"Value":{"Sequence":"1"}});
        assert!(InteractionReceipt(&Value.to_string()).is_ok());
        let mut Extra = Value.clone();
        Extra["unexpected"] = json!(true);
        assert!(InteractionReceipt(&Extra.to_string()).is_err());
        let mut Nested = Value;
        Nested["Preview"]["JobInteraction"]["Request"]["unexpected"] = json!(true);
        assert!(InteractionReceipt(&Nested.to_string()).is_err());
    }
}
