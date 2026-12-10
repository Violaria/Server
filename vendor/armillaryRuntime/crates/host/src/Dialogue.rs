//! `AskUserQuestion`, `EnterPlanMode` and `ExitPlanMode`: the model asks the
//! person, who answers where the Session's approval requests are shown.
use crate::*;
use ArmillaryCore::{ToolSpec, Dialogue, digest, ToolAttributePolicy};

fn schema(tool: &str) -> Value {
    serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("JSON")["$defs"]
        [format!("{tool}Input")]
    .clone()
}

/// The tools, as every Session that lists them sees them.
pub(crate) fn specs() -> Vec<ToolSpec> {
    [
        (
            Dialogue::ASK,
            "dialogue.ask",
            "Ask the operator one to four questions, each with two to four options to choose from. The operator may also answer in their own words. Ask when the work depends on a decision that is the operator's to make.",
        ),
        (
            Dialogue::ENTER_PLAN,
            "dialogue.enterPlan",
            "Ask the operator to plan the work before anything is changed. Use it for work with several possible approaches.",
        ),
        (
            Dialogue::EXIT_PLAN,
            "dialogue.exitPlan",
            "Present the plan of the work, in Markdown, for the operator's approval. Approval ends plan mode.",
        ),
    ]
    .into_iter()
    .map(|(name, display, description)| {
        let schema = schema(name);
        ToolSpec {
            name: name.into(),
            description: description.into(),
            implementationDigest: digest(
                &ArmillaryCore::StableJson::toVec(
                    &json!({"version":"dialogue","name":name,"schema":schema,"description":description}),
                )
                .expect("JSON"),
            ),
            inputSchema: schema,
            outputSchema: json!({"type":"object"}),
            sideEffect: SideEffect::None,
            attributes: ToolAttributePolicy::alwaysApproved(
                display,
                "permission.dialogueApproval",
                ArmillaryProtocol::ToolScope::Main,
            ),
        }
    })
    .collect()
}

pub(crate) fn validate(call: &ToolCall) -> Result<ToolSpec> {
    ArmillaryProtocol::ValidateDocument(&format!("{}Input", call.name), &call.arguments)
        .map_err(|error| Fault::new("tool.invalidArguments", error))?;
    specs()
        .into_iter()
        .find(|spec| spec.name == call.name)
        .ok_or_else(|| Fault::new("tool.missing", "Tool is not available"))
}

/// The result of a call the person has answered.
pub(crate) async fn invoke(
    store: &Store,
    context: &SessionContext,
    call: &ToolCall,
) -> Result<ToolResult> {
    validate(call)?;
    let decider = store.callDecider(&context.runId, &call.id).await?;
    let (by, answers) = match decider {
        Some(decider) => (decider.setBy, decider.answers.unwrap_or_default()),
        None => {
            return Err(Fault::new(
                "permission.dialogueApproval",
                "No person answered this call",
            ));
        }
    };
    let content =
        match call.name.as_str() {
            Dialogue::ASK => {
                let questions = call.arguments["questions"].as_array();
                let answered: Vec<_> = questions
                .into_iter()
                .flatten()
                .zip(answers.iter().map(String::as_str).chain(std::iter::repeat("")))
                .map(|(question, answer)| json!({"question":question["question"],"answer":answer}))
                .collect();
                json!({ "answers": answered })
            }
            Dialogue::ENTER_PLAN => {
                store
                    .setApprovalMode(&context.sessionId, "plan", &by)
                    .await?;
                json!({"planMode":true,"instructions":Dialogue::PLANNING})
            }
            _ => match answers.into_iter().find(|answer| !answer.trim().is_empty()) {
                // The person wants the plan changed and says how.
                Some(feedback) => json!({"approved":false,"feedback":feedback}),
                None => {
                    if store.approvalMode(&context.sessionId).await?.mode
                        == ArmillaryProtocol::ApprovalMode::Plan
                    {
                        store
                            .setApprovalMode(&context.sessionId, "ask", &by)
                            .await?;
                    }
                    json!({"approved":true})
                }
            },
        };
    Ok(ToolResult {
        callId: call.id.clone(),
        name: call.name.clone(),
        content,
        isError: false,
        artifacts: vec![],
        receipt: None,
        skill: None,
    })
}

/// Tells a Run that its Session plans.
pub(crate) async fn describe(store: &Store, context: &mut SessionContext) {
    let planning = store
        .approvalMode(&context.sessionId)
        .await
        .is_ok_and(|mode| mode.mode == ArmillaryProtocol::ApprovalMode::Plan);
    if planning && let Some(prompt) = context.snapshot.prompts.get_mut("system") {
        prompt.content.push_str("\n\n");
        prompt.content.push_str(Dialogue::PLANNING);
        prompt.sha256 = digest(prompt.content.as_bytes());
    }
}
