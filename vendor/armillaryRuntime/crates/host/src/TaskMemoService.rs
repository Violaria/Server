//! `TaskMemo`: the model keeps the Session's task memo, which a compaction
//! checkpoint carries past the summary.
use crate::*;
use ArmillaryCore::{ToolSpec, digest, TaskMemoCommands};
use ArmillaryProtocol::TaskMemoInput;

pub(crate) use TaskMemoCommands::TOOL;

/// The tool as every Session sees it, with the configured description.
pub(crate) fn spec(description: &str) -> ToolSpec {
    let schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("JSON")["$defs"]
        ["TaskMemoInput"]
        .clone();
    ToolSpec {
        name: TOOL.into(),
        implementationDigest: digest(
            &ArmillaryCore::StableJson::toVec(
                &json!({"version":"taskMemo","schema":schema,"description":description}),
            )
            .expect("JSON"),
        ),
        description: description.into(),
        inputSchema: schema,
        outputSchema: json!({"type":"object"}),
        sideEffect: SideEffect::None,
        attributes: ArmillaryCore::ToolAttributePolicy::declared(
            "taskMemo",
            ArmillaryProtocol::ToolApprovalKind::Never,
            ArmillaryProtocol::ToolScope::Main,
        ),
    }
}

/// Reads or updates the memo; the result is the memo as the model sees it.
pub(crate) async fn invoke(
    store: &Store,
    context: &SessionContext,
    call: &ToolCall,
) -> Result<ToolResult> {
    let input: TaskMemoInput = serde_json::from_value(call.arguments.clone())
        .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
    let memo = if input.operation == "read" {
        store.taskMemo(&context.sessionId).await?
    } else {
        Some(
            store
                .updateTaskMemo(&context.sessionId, &context.runId, &call.id, &input)
                .await?,
        )
    };
    let content = match memo {
        Some(memo) => json!(TaskMemoCommands::modelCopy(&memo)),
        None => json!({"revision":0,"tasks":[],"quotes":[]}),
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
