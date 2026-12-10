use armillaryCore::{Fault, Result, SessionContext, ToolSpec, toolAttributes};
use armillaryProtocol::{SideEffect, ToolApprovalKind, ToolCall, ToolResult, ToolScope};
use serde_json::json;

pub(crate) const NAME: &str = "ListTools";

pub(crate) fn specification() -> ToolSpec {
    ToolSpec {
        name: NAME.into(),
        description: "List the tools authorized for this execution.".into(),
        inputSchema: json!({"type":"object","additionalProperties":false}),
        outputSchema: json!({
            "type":"object","required":["tools"],"additionalProperties":false,
            "properties":{"tools":{"type":"array","items":{
                "type":"object","required":["name","description"],"additionalProperties":false,
                "properties":{"name":{"type":"string"},"description":{"type":"string"}}
            }}}
        }),
        sideEffect: SideEffect::None,
        implementationDigest: "armillaryListTools".into(),
        attributes: toolAttributes::declared("tool.list", ToolApprovalKind::Never, ToolScope::Both),
    }
}

pub(crate) fn validate(call: &ToolCall) -> Result<ToolSpec> {
    if call
        .arguments
        .as_object()
        .is_some_and(|arguments| arguments.is_empty())
    {
        return Ok(specification());
    }
    Err(Fault::new(
        "tool.invalidArguments",
        "ListTools takes no arguments",
    ))
}

pub(crate) fn list(context: &SessionContext, call: &ToolCall) -> ToolResult {
    let tools: Vec<_> = context
        .snapshot
        .toolDefinitions
        .iter()
        .map(|tool| json!({"name":tool.name,"description":tool.description}))
        .collect();
    ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: json!({"tools":tools}),
        isError: false,
        artifacts: vec![],
        receipt: None,
    }
}
