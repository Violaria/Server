use super::*;

pub(super) use ArmillaryServerPorts::TriggerPolicy::{Next, NotExpired};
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
    Schemas: &ArmillaryServerPorts::Schemas::SchemaCache,
    Definition: &TriggerDefinition,
    Now: u64,
) -> Result<()> {
    ValidateDocument("TriggerDefinition", &json!(Definition))
        .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
    if ArmillaryServerPorts::StableJson::ToVec(Definition)
        .expect("JSON")
        .len()
        > crate::Limits::TriggerDefinitionBytes
    {
        return Err(Fault::New(
            "Trigger.Limit",
            format!(
                "Trigger definition exceeds {}",
                ArmillaryServerPorts::Limits::ByteSize(crate::Limits::TriggerDefinitionBytes)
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
                        ArmillaryServerPorts::Calendar::HorizonDays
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
        // The mailbox is resolved through the trigger's Recipe when it is watched.
        TriggerSchedule::Mail(_) => {}
    }
    Ok(())
}
pub(super) fn Payload(
    Schemas: &ArmillaryServerPorts::Schemas::SchemaCache,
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
    if ArmillaryServerPorts::StableJson::ToVec(&Request.Payload)
        .expect("JSON")
        .len()
        > crate::Limits::TriggerPayloadBytes
    {
        return Err(Fault::New(
            "Trigger.Payload",
            format!(
                "Event payload exceeds {}",
                ArmillaryServerPorts::Limits::ByteSize(crate::Limits::TriggerPayloadBytes)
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
    let Mail = matches!(Definition.Schedule, TriggerSchedule::Mail(_));
    let (Input, Workflow) = match &Definition.Action {
        TriggerAction::Prompt(Action) => (
            if Mail {
                super::Mail::Prompt(&Action.Input, Payload)
            } else if Event && Action.EventPayload {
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
                Input: if Mail || Event && Action.EventPayload {
                    Payload.clone()
                } else {
                    Action.Input.clone()
                },
            };
            (
                ArmillaryServerPorts::StableJson::ToString(&Workflow).expect("JSON"),
                Some(Workflow),
            )
        }
    };
    let Request = RunRequest {
        TimeZone: None,
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Skill: None,
        Input,
        AttemptOf: None,
        Driven: None,
        Workflow,
        Attachments: None,
    };
    crate::Api::ValidateRun(&Request)?;
    Ok(Request)
}
