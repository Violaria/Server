//! `TaskMemo`: the model keeps the Session's task memo, which a compaction
//! checkpoint carries past the summary.
use crate::*;
use ArmillaryProtocol::TaskMemoInput;
use ArmillaryServerPorts::{Digest, TaskMemoCommands, ToolSpec};

pub(crate) use TaskMemoCommands::Tool;

/// The tool as every Session sees it, with the configured description.
pub(crate) fn Spec(Description: &str) -> ToolSpec {
    let Schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("JSON")["$defs"]
        ["TaskMemoInput"]
        .clone();
    ToolSpec {
        Freeform: None,
        Name: Tool.into(),
        ImplementationDigest: Digest(
            &ArmillaryServerPorts::StableJson::ToVec(
                &json!({"Version":"TaskMemo","Schema":Schema,"Description":Description}),
            )
            .expect("JSON"),
        ),
        Description: Description.into(),
        InputSchema: Schema,
        OutputSchema: json!({"type":"object"}),
        SideEffect: SideEffect::None,
        Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
            "TaskMemo",
            ArmillaryProtocol::ToolApprovalKind::Never,
            ArmillaryProtocol::ToolScope::Main,
        ),
    }
}

/// Reads or updates the memo; the result is the memo as the model sees it.
pub(crate) async fn Invoke(
    Store: &Store,
    Context: &SessionContext,
    Call: &ToolCall,
) -> Result<ToolResult> {
    let Input: TaskMemoInput = serde_json::from_value(Call.Arguments.clone())
        .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
    let Memo = if Input.Operation == "Read" {
        Store.TaskMemo(&Context.SessionId).await?
    } else {
        Some(
            Store
                .UpdateTaskMemo(&Context.SessionId, &Context.RunId, &Call.Id, &Input)
                .await?,
        )
    };
    let Content = match Memo {
        Some(Memo) => json!(TaskMemoCommands::ModelCopy(&Memo)),
        None => json!({"Revision":0,"Tasks":[],"Quotes":[]}),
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
