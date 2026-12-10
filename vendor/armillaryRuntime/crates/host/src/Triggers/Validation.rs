use super::*;

pub(super) fn notExpired(definition: &TriggerDefinition, now: u64) -> Result<()> {
    if definition.expiresAtUnixMs != 0 && now >= definition.expiresAtUnixMs {
        return Err(Fault::new(
            "trigger.expired",
            "Trigger expiration has passed",
        ));
    }
    Ok(())
}
pub(super) fn next(definition: &TriggerDefinition, after: u64) -> Result<Option<(u64, u64)>> {
    let TriggerSchedule::Cron(schedule) = &definition.schedule else {
        return Ok(None);
    };
    let nominal = Calendar::next(
        &schedule.expression,
        &schedule.timezone,
        &schedule.fold,
        after,
    )?;
    nominal
        .map(|nominal| {
            Ok((
                nominal,
                Calendar::dueAt(&definition.id, nominal, schedule.jitterSeconds)?,
            ))
        })
        .transpose()
}
fn localSchema(value: &Value, depth: usize) -> Result<()> {
    if depth > 32 {
        return Err(Fault::new(
            "trigger.schema",
            "Event schema nesting exceeds 32",
        ));
    }
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if (key == "$ref" || key == "$dynamicRef")
                    && value.as_str().is_none_or(|text| !text.starts_with('#'))
                {
                    return Err(Fault::new(
                        "trigger.schema",
                        "Event schemas may only reference local definitions",
                    ));
                }
                localSchema(value, depth + 1)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                localSchema(item, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}
pub(super) fn definition(
    schemas: &ArmillaryCore::Schemas::SchemaCache,
    definition: &TriggerDefinition,
    now: u64,
) -> Result<()> {
    ValidateDocument("TriggerDefinition", &json!(definition))
        .map_err(|error| Fault::new("trigger.invalid", error))?;
    if ArmillaryCore::StableJson::toVec(definition)
        .expect("JSON")
        .len()
        > crate::Limits::TRIGGER_DEFINITION_BYTES
    {
        return Err(Fault::new(
            "trigger.limit",
            format!(
                "Trigger definition exceeds {}",
                ArmillaryCore::Limits::byteSize(crate::Limits::TRIGGER_DEFINITION_BYTES)
            ),
        ));
    }
    notExpired(definition, now)?;
    match &definition.schedule {
        TriggerSchedule::Cron(_) => {
            let (nominal, due) = next(definition, now)?.ok_or_else(|| {
                Fault::new(
                    "trigger.calendar",
                    format!(
                        "No occurrence within {} days",
                        ArmillaryCore::Calendar::HORIZON_DAYS
                    ),
                )
            })?;
            if definition.expiresAtUnixMs != 0
                && (nominal >= definition.expiresAtUnixMs || due >= definition.expiresAtUnixMs)
            {
                return Err(Fault::new(
                    "trigger.expired",
                    "No occurrence before expiration",
                ));
            }
        }
        TriggerSchedule::Event(event) => {
            let schema = json!(event.payloadSchema);
            localSchema(&schema, 0)?;
            schemas
                .compiled(&schema)
                .map_err(|error| Fault::new("trigger.schema", error))?;
        }
    }
    Ok(())
}
pub(super) fn payload(
    schemas: &ArmillaryCore::Schemas::SchemaCache,
    definition: &TriggerDefinition,
    request: &TriggerEventRequest,
) -> Result<()> {
    ValidateDocument("TriggerEventRequest", &json!(request))
        .map_err(|error| Fault::new("trigger.invalid", error))?;
    let TriggerSchedule::Event(event) = &definition.schedule else {
        return Err(Fault::new(
            "trigger.kind",
            "Trigger is not an event receiver",
        ));
    };
    if definition.revision != request.revision || request.name != event.name {
        return Err(Fault::new(
            "trigger.event",
            "Event name or revision differs",
        ));
    }
    if ArmillaryCore::StableJson::toVec(&request.payload)
        .expect("JSON")
        .len()
        > crate::Limits::TRIGGER_PAYLOAD_BYTES
    {
        return Err(Fault::new(
            "trigger.payload",
            format!(
                "Event payload exceeds {}",
                ArmillaryCore::Limits::byteSize(crate::Limits::TRIGGER_PAYLOAD_BYTES)
            ),
        ));
    }
    let validator = schemas
        .compiled(&json!(event.payloadSchema))
        .map_err(|error| Fault::new("trigger.schema", error))?;
    validator
        .validate(&request.payload)
        .map_err(|error| Fault::new("trigger.payload", error.to_string()))
}
pub(super) fn runRequest(definition: &TriggerDefinition, payload: &Value) -> Result<RunRequest> {
    let event = matches!(definition.schedule, TriggerSchedule::Event(_));
    let (input, workflow) = match &definition.action {
        TriggerAction::Prompt(action) => (
            if event && action.eventPayload {
                format!("{}\n\n{}", action.input, payload)
            } else {
                action.input.clone()
            },
            None,
        ),
        TriggerAction::Workflow(action) => {
            let workflow = WorkflowRunInput {
                confirmationDigest: None,
                candidate: None,
                workflow: action.workflow.clone(),
                input: if event && action.eventPayload {
                    payload.clone()
                } else {
                    action.input.clone()
                },
            };
            (
                ArmillaryCore::StableJson::toString(&workflow).expect("JSON"),
                Some(workflow),
            )
        }
    };
    let request = RunRequest {
        compactionWindow: None,
        controls: None,
        compaction: None,
        skill: None,
        input,
        attemptOf: None,
        workflow,
        attachments: None,
    };
    crate::Api::validateRun(&request)?;
    Ok(request)
}
impl Host {
    pub(crate) async fn triggerSnapshot(
        &self,
        definition: &TriggerDefinition,
        session: &str,
    ) -> Result<(SessionSnapshot, String)> {
        let workspace = self
            .tools
            .workspaces
            .get(&definition.workspaceId)
            .ok_or_else(|| {
                Fault::new(
                    "workspace.notAuthorized",
                    "Trigger workspace is unavailable",
                )
            })?;
        let values = BTreeMap::from([
            ("sessionId".into(), session.into()),
            ("workspaceId".into(), definition.workspaceId.clone()),
        ]);
        let mut snapshot = self.store.resolve(&definition.recipe, &values).await?;
        self.capabilities.pin(&mut snapshot).await?;
        self.pinModelRoutes(&mut snapshot).await?;
        self.store.pinModelSelectors(&mut snapshot, &values).await?;
        snapshot.toolDefinitions = self.pinnedTools(&snapshot);
        snapshot.workspaceFingerprint = Some(workspace.fingerprint()?);
        self.validateSnapshot(&snapshot)?;
        if let TriggerAction::Workflow(action) = &definition.action
            && (!crate::Jobs::submissionAllowed(&snapshot.recipe.permissions)
                || snapshot
                    .workflowDefinitions
                    .as_ref()
                    .is_none_or(|defs| !defs.contains_key(&action.workflow)))
        {
            return Err(Fault::new(
                "trigger.workflow",
                "Recipe must authorize StartJob and bind the selected workflow",
            ));
        }
        let hash = digest(&ArmillaryCore::StableJson::toVec(&snapshot).expect("JSON"));
        Ok((snapshot, hash))
    }
}
