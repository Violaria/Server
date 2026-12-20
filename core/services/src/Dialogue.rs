//! `AskUserQuestion`, `EnterPlanMode` and `ExitPlanMode`: the model asks the
//! person, who answers where the Session's approval requests are shown.
use crate::*;
use ArmillaryServerPorts::{Dialogue, Digest, ToolAttributePolicy, ToolSpec};

fn Schema(Tool: &str) -> Value {
    serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("JSON")["$defs"]
        [format!("{Tool}Input")]
    .clone()
}

/// The tools, as every Session that lists them sees them.
pub(crate) fn Specs() -> Vec<ToolSpec> {
    [
        (
            Dialogue::Ask,
            "Dialogue.Ask",
            "Ask the operator one to four questions, each with two to four options to choose from. The operator may also answer in their own words. Ask when the work depends on a decision that is the operator's to make.",
        ),
        (
            Dialogue::EnterPlan,
            "Dialogue.EnterPlan",
            "Ask the operator to plan the work before anything is changed. Use it for work with several possible approaches.",
        ),
        (
            Dialogue::ExitPlan,
            "Dialogue.ExitPlan",
            "Present the plan of the work, in Markdown, for the operator's approval. Approval ends plan mode.",
        ),
    ]
    .into_iter()
    .map(|(Name, Display, Description)| {
        let Schema = Schema(Name);
        ToolSpec {
            Freeform: None,
            Name: Name.into(),
            Description: Description.into(),
            ImplementationDigest: Digest(
                &ArmillaryServerPorts::StableJson::ToVec(
                    &json!({"Version":"dialogue","Name":Name,"Schema":Schema,"Description":Description}),
                )
                .expect("JSON"),
            ),
            InputSchema: Schema,
            OutputSchema: json!({"type":"object"}),
            SideEffect: SideEffect::None,
            Attributes: ToolAttributePolicy::AlwaysApproved(
                Display,
                "Permission.DialogueApproval",
                ArmillaryProtocol::ToolScope::Main,
            ),
        }
    })
    .collect()
}

pub(crate) fn Validate(Call: &ToolCall) -> Result<ToolSpec> {
    ArmillaryProtocol::ValidateDocument(&format!("{}Input", Call.Name), &Call.Arguments)
        .map_err(|Error| Fault::New("Tool.InvalidArguments", Error))?;
    Specs()
        .into_iter()
        .find(|Spec| Spec.Name == Call.Name)
        .ok_or_else(|| Fault::New("Tool.Missing", "Tool is not available"))
}

/// The result of a call the person has answered.
pub(crate) async fn Invoke(
    Store: &Store,
    Context: &SessionContext,
    Call: &ToolCall,
) -> Result<ToolResult> {
    Validate(Call)?;
    let Decider = Store.CallDecider(&Context.RunId, &Call.Id).await?;
    let (By, Answers) = match Decider {
        Some(Decider) => (
            Decider.SetBy,
            match Decider.Answers {
                Some(Explicit) => Explicit,
                // No answers were supplied.
                None => Default::default(),
            },
        ),
        None => {
            return Err(Fault::New(
                "Permission.DialogueApproval",
                "No person answered this call",
            ));
        }
    };
    let Content =
        match Call.Name.as_str() {
            Dialogue::Ask => {
                let Questions = Call.Arguments["Questions"].as_array();
                let Answered: Vec<_> = Questions
                .into_iter()
                .flatten()
                .zip(Answers.iter().map(String::as_str).chain(std::iter::repeat("")))
                .map(|(Question, Answer)| json!({"Question":Question["Question"],"Answer":Answer}))
                .collect();
                json!({ "Answers": Answered })
            }
            Dialogue::EnterPlan => {
                Store
                    .SetApprovalMode(&Context.SessionId, "Plan", &By)
                    .await?;
                json!({"PlanMode":true,"Instructions":Dialogue::Planning})
            }
            _ => match Answers.into_iter().find(|Answer| !Answer.trim().is_empty()) {
                // The person wants the plan changed and says how.
                Some(Feedback) => json!({"Approved":false,"Feedback":Feedback}),
                None => {
                    if Store.ApprovalMode(&Context.SessionId).await?.Mode
                        == ArmillaryProtocol::ApprovalMode::Plan
                    {
                        Store
                            .SetApprovalMode(&Context.SessionId, "Ask", &By)
                            .await?;
                    }
                    json!({"Approved":true})
                }
            },
        };
    Ok(ToolResult {
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content,
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
        Skill: None,
    })
}

/// Tells a Run that its Session plans.
pub(crate) async fn Describe(Store: &Store, Context: &mut SessionContext) {
    let Planning = Store
        .ApprovalMode(&Context.SessionId)
        .await
        .is_ok_and(|Mode| Mode.Mode == ArmillaryProtocol::ApprovalMode::Plan);
    if Planning && let Some(Prompt) = Context.Snapshot.Prompts.get_mut("System") {
        Prompt.Content.push_str("\n\n");
        Prompt.Content.push_str(Dialogue::Planning);
        Prompt.Sha256 = Digest(Prompt.Content.as_bytes());
    }
}
