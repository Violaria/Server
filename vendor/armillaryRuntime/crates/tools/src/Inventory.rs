use ArmillaryCore::{Fault, Result, SessionContext, ToolSpec, ToolAttributePolicy};
use ArmillaryProtocol::{SideEffect, ToolApprovalKind, ToolCall, ToolResult, ToolScope};
use serde_json::json;

pub(crate) const NAME: &str = "ListTools";

pub(crate) use ArmillaryCore::DeferredTools::SEARCH;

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
        attributes: ToolAttributePolicy::declared("tool.list", ToolApprovalKind::Never, ToolScope::Both),
    }
}

pub(crate) fn searchSpecification() -> ToolSpec {
    ToolSpec {
        name: SEARCH.into(),
        description: "Find deferred tools. A deferred tool is known by its name alone until this tool returns its definition; from then on it can be called. The query is `select:` followed by tool names separated by commas, or words to look for in names and descriptions.".into(),
        inputSchema: json!({"type":"object","additionalProperties":false,"required":["query"],
            "properties":{"query":{"type":"string","minLength":1,"maxLength":1024}}}),
        outputSchema: json!({
            "type":"object","required":["tools"],"additionalProperties":false,
            "properties":{"tools":{"type":"array","items":{
                "type":"object","required":["name","description","inputSchema"],"additionalProperties":false,
                "properties":{"name":{"type":"string"},"description":{"type":"string"},"inputSchema":{}}
            }}}
        }),
        sideEffect: SideEffect::None,
        implementationDigest: "armillaryToolSearch".into(),
        attributes: ToolAttributePolicy::declared("tool.search", ToolApprovalKind::Never, ToolScope::Both),
    }
}

pub(crate) fn validateSearch(call: &ToolCall) -> Result<ToolSpec> {
    if call.arguments.as_object().is_some_and(|arguments| {
        arguments.len() == 1
            && arguments
                .get("query")
                .and_then(|query| query.as_str())
                .is_some_and(|query| !query.trim().is_empty() && query.len() <= 4096)
    }) {
        return Ok(searchSpecification());
    }
    Err(Fault::new(
        "tool.invalidArguments",
        "ToolSearch takes a query",
    ))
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
