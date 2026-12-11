use super::*;

pub(super) fn NotExpired(Definition: &TriggerDefinition, Now: u64) -> Result<()> {
    if Definition.ExpiresAtUnixMs != 0 && Now >= Definition.ExpiresAtUnixMs {
        return Err(Fault::New(
            "Trigger.Expired",
            "Trigger expiration has passed",
        ));
    }
    Ok(())
}
pub(super) fn Next(Definition: &TriggerDefinition, After: u64) -> Result<Option<(u64, u64)>> {
    let TriggerSchedule::Cron(Schedule) = &Definition.Schedule else {
        return Ok(None);
    };
    let Nominal = Calendar::Next(
        &Schedule.Expression,
        &Schedule.Timezone,
        &Schedule.Fold,
        After,
    )?;
    Nominal
        .map(|Nominal| {
            Ok((
                Nominal,
                Calendar::DueAt(&Definition.Id, Nominal, Schedule.JitterSeconds)?,
            ))
        })
        .transpose()
}
fn LocalSchema(Value: &Value, Depth: usize) -> Result<()> {
    if Depth > 32 {
        return Err(Fault::New(
            "Trigger.Schema",
            "Event schema nesting exceeds 32",
        ));
    }
    match Value {
        Value::Object(Map) => {
            for (Key, Value) in Map {
                if (Key == "$ref" || Key == "$dynamicRef")
                    && Value.as_str().is_none_or(|Text| !Text.starts_with('#'))
                {
                    return Err(Fault::New(
                        "Trigger.Schema",
                        "Event schemas may only reference local definitions",
                    ));
                }
                LocalSchema(Value, Depth + 1)?;
            }
        }
        Value::Array(Items) => {
            for Item in Items {
                LocalSchema(Item, Depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}
pub(super) fn Definition(
    Schemas: &ArmillaryCore::Schemas::SchemaCache,
    Definition: &TriggerDefinition,
    Now: u64,
) -> Result<()> {
    ValidateDocument("TriggerDefinition", &json!(Definition))
        .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
    if ArmillaryCore::StableJson::ToVec(Definition)
        .expect("JSON")
        .len()
        > crate::Limits::TriggerDefinitionBytes
    {
        return Err(Fault::New(
            "Trigger.Limit",
            format!(
                "Trigger definition exceeds {}",
                ArmillaryCore::Limits::ByteSize(crate::Limits::TriggerDefinitionBytes)
            ),
        ));
    }
    NotExpired(Definition, Now)?;
    match &Definition.Schedule {
        TriggerSchedule::Cron(_) => {
            let (Nominal, Due) = Next(Definition, Now)?.ok_or_else(|| {
                Fault::New(
                    "Trigger.Calendar",
                    format!(
                        "No occurrence within {} days",
                        ArmillaryCore::Calendar::HorizonDays
                    ),
                )
            })?;
            if Definition.ExpiresAtUnixMs != 0
                && (Nominal >= Definition.ExpiresAtUnixMs || Due >= Definition.ExpiresAtUnixMs)
            {
                return Err(Fault::New(
                    "Trigger.Expired",
                    "No occurrence before expiration",
                ));
            }
        }
        TriggerSchedule::Event(Event) => {
            let Schema = json!(Event.PayloadSchema);
            LocalSchema(&Schema, 0)?;
            Schemas
                .Compiled(&Schema)
                .map_err(|Error| Fault::New("Trigger.Schema", Error))?;
        }
    }
    Ok(())
}
pub(super) fn Payload(
    Schemas: &ArmillaryCore::Schemas::SchemaCache,
    Definition: &TriggerDefinition,
    Request: &TriggerEventRequest,
) -> Result<()> {
    ValidateDocument("TriggerEventRequest", &json!(Request))
        .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
    let TriggerSchedule::Event(Event) = &Definition.Schedule else {
        return Err(Fault::New(
            "Trigger.Kind",
            "Trigger is not an event receiver",
        ));
    };
    if Definition.Revision != Request.Revision || Request.Name != Event.Name {
        return Err(Fault::New(
            "Trigger.Event",
            "Event name or revision differs",
        ));
    }
    if ArmillaryCore::StableJson::ToVec(&Request.Payload)
        .expect("JSON")
        .len()
        > crate::Limits::TriggerPayloadBytes
    {
        return Err(Fault::New(
            "Trigger.Payload",
            format!(
                "Event payload exceeds {}",
                ArmillaryCore::Limits::ByteSize(crate::Limits::TriggerPayloadBytes)
            ),
        ));
    }
    let Validator = Schemas
        .Compiled(&json!(Event.PayloadSchema))
        .map_err(|Error| Fault::New("Trigger.Schema", Error))?;
    Validator
        .validate(&Request.Payload)
        .map_err(|Error| Fault::New("Trigger.Payload", Error.to_string()))
}
pub(super) fn RunRequest(Definition: &TriggerDefinition, Payload: &Value) -> Result<RunRequest> {
    let Event = matches!(Definition.Schedule, TriggerSchedule::Event(_));
    let (Input, Workflow) = match &Definition.Action {
        TriggerAction::Prompt(Action) => (
            if Event && Action.EventPayload {
                format!("{}\n\n{}", Action.Input, Payload)
            } else {
                Action.Input.clone()
            },
            None,
        ),
        TriggerAction::Workflow(Action) => {
            let Workflow = WorkflowRunInput {
                ConfirmationDigest: None,
                Candidate: None,
                Workflow: Action.Workflow.clone(),
                Input: if Event && Action.EventPayload {
                    Payload.clone()
                } else {
                    Action.Input.clone()
                },
            };
            (
                ArmillaryCore::StableJson::ToString(&Workflow).expect("JSON"),
                Some(Workflow),
            )
        }
    };
    let Request = RunRequest {
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Skill: None,
        Input,
        AttemptOf: None,
        Workflow,
        Attachments: None,
    };
    crate::Api::ValidateRun(&Request)?;
    Ok(Request)
}
impl Host {
    pub(crate) async fn TriggerSnapshot(
        &self,
        Definition: &TriggerDefinition,
        Session: &str,
    ) -> Result<(SessionSnapshot, String)> {
        // Each configuration ID resolves once; the snapshot keeps the revisions.
        let (mut Snapshot, Revisions) = ArmillaryStore::References::Resolving(
            BTreeMap::new(),
            self.ResolveTrigger(Definition, Session),
        )
        .await?;
        Snapshot.ConfigurationRevisions = Some(Revisions);
        let Hash = Digest(&ArmillaryCore::StableJson::ToVec(&Snapshot).expect("JSON"));
        Ok((Snapshot, Hash))
    }
    async fn ResolveTrigger(
        &self,
        Definition: &TriggerDefinition,
        Session: &str,
    ) -> Result<SessionSnapshot> {
        let Workspace = self
            .Tools
            .Workspaces
            .get(&Definition.WorkspaceId)
            .ok_or_else(|| {
                Fault::New(
                    "Workspace.NotAuthorized",
                    "Trigger workspace is unavailable",
                )
            })?;
        let Values = BTreeMap::from([
            ("sessionId".into(), Session.into()),
            ("workspaceId".into(), Definition.WorkspaceId.clone()),
        ]);
        let Recipe = self.Store.Exact("Recipes", &Definition.Recipe).await?;
        let mut Snapshot = self.Store.Resolve(&Recipe, &Values).await?;
        self.Capabilities.Pin(&mut Snapshot).await?;
        self.PinModelRoutes(&mut Snapshot, None).await?;
        self.Store.PinModelSelectors(&mut Snapshot, &Values).await?;
        Snapshot.ToolDefinitions = self.PinnedTools(&Snapshot);
        Snapshot.WorkspaceFingerprint = Some(Workspace.Fingerprint()?);
        self.ValidateSnapshot(&Snapshot)?;
        if let TriggerAction::Workflow(Action) = &Definition.Action
            && (!crate::Jobs::SubmissionAllowed(&Snapshot.Recipe.Permissions)
                || Snapshot
                    .WorkflowDefinitions
                    .as_ref()
                    .is_none_or(|Defs| !Defs.contains_key(&Action.Workflow)))
        {
            return Err(Fault::New(
                "Trigger.Workflow",
                "Recipe must authorize StartJob and bind the selected workflow",
            ));
        }
        Ok(Snapshot)
    }
}
