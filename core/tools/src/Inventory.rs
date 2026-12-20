use ArmillaryProtocol::{SideEffect, ToolApprovalKind, ToolCall, ToolResult, ToolScope};
use ArmillaryServerPorts::{Fault, Result, SessionContext, ToolAttributePolicy, ToolSpec};
use serde_json::json;

pub(crate) const Name: &str = "ListTools";

pub(crate) use ArmillaryServerPorts::DeferredTools::SearchTool;

pub(crate) fn Specification() -> ToolSpec {
    ToolSpec {
        Freeform: None,
        Name: Name.into(),
        Description: "List the tools authorized for this execution.".into(),
        InputSchema: json!({"type":"object","additionalProperties":false}),
        OutputSchema: json!({
            "type":"object","required":["Tools"],"additionalProperties":false,
            "properties":{"Tools":{"type":"array","items":{
                "type":"object","required":["Name","Description"],"additionalProperties":false,
                "properties":{"Name":{"type":"string"},"Description":{"type":"string"}}
            }}}
        }),
        SideEffect: SideEffect::None,
        ImplementationDigest: "armillaryListTools".into(),
        Attributes: ToolAttributePolicy::Declared(
            "Tool.List",
            ToolApprovalKind::Never,
            ToolScope::Both,
        ),
    }
}

pub(crate) fn SearchSpecification() -> ToolSpec {
    ToolSpec {
        Freeform: None,
        Name: SearchTool.into(),
        Description: "Find deferred tools. A deferred tool is known by its name alone until this tool returns its definition; from then on it can be called. The query is `select:` followed by tool names separated by commas, or words to look for in names and descriptions.".into(),
        InputSchema: json!({"type":"object","additionalProperties":false,"required":["Query"],
            "properties":{"Query":{"type":"string","minLength":1,"maxLength":1024}}}),
        OutputSchema: json!({
            "type":"object","required":["Tools"],"additionalProperties":false,
            "properties":{"Tools":{"type":"array","items":{
                "type":"object","required":["Name","Description"],"additionalProperties":false,
                "properties":{"Name":{"type":"string"},"Description":{"type":"string"}}
            }}}
        }),
        SideEffect: SideEffect::None,
        ImplementationDigest: "armillaryToolSearch".into(),
        Attributes: ToolAttributePolicy::Declared("Tool.Search", ToolApprovalKind::Never, ToolScope::Both),
    }
}

pub(crate) fn ValidateSearch(Call: &ToolCall) -> Result<ToolSpec> {
    if Call.Arguments.as_object().is_some_and(|Arguments| {
        Arguments.len() == 1
            && Arguments
                .get("Query")
                .and_then(|Query| Query.as_str())
                .is_some_and(|Query| !Query.trim().is_empty() && Query.len() <= 4096)
    }) {
        return Ok(SearchSpecification());
    }
    Err(Fault::New(
        "Tool.InvalidArguments",
        "ToolSearch takes a query",
    ))
}

pub(crate) fn Validate(Call: &ToolCall) -> Result<ToolSpec> {
    if Call
        .Arguments
        .as_object()
        .is_some_and(|Arguments| Arguments.is_empty())
    {
        return Ok(Specification());
    }
    Err(Fault::New(
        "Tool.InvalidArguments",
        "ListTools takes no arguments",
    ))
}

pub(crate) fn List(Context: &SessionContext, Call: &ToolCall) -> ToolResult {
    let Tools: Vec<_> = Context
        .Snapshot
        .ToolDefinitions
        .iter()
        .map(|Tool| json!({"Name":Tool.Name,"Description":Tool.Description}))
        .collect();
    ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({"Tools":Tools}),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
    }
}

#[cfg(test)]
mod SearchTests {
    use super::*;
    use ArmillaryProtocol::{NativeToolPermission, SessionSnapshot};
    use ArmillaryServerPorts::DeferredTools;

    #[test]
    fn ToolSearchNamesGrantedProviderToolsAndDescribesItsResult() {
        let mut Snapshot: SessionSnapshot =
            serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
        let Search = SearchSpecification();
        let mut Start = Snapshot.ToolDefinitions[0].clone();
        Start.Name = "StartJob".into();
        Start.Description = "Start a background Job.".into();
        Snapshot.ToolDefinitions.extend([Search.clone(), Start]);
        let Permissions = &mut Snapshot.Recipe.Permissions;
        Permissions.DeferredTools = Some(vec!["StartJob".into()]);
        Permissions.NativeTools = Some(vec![
            NativeToolPermission {
                Driver: Snapshot.Instance.Driver.clone(),
                Tool: "web_search".into(),
            },
            NativeToolPermission {
                Driver: "AnotherDriver".into(),
                Tool: "image_generation".into(),
            },
        ]);
        let Visible = DeferredTools::Visible(&Snapshot, &[]);
        let Description = &Visible
            .iter()
            .find(|Tool| Tool.Name == SearchTool)
            .unwrap()
            .Description;
        assert!(Description.contains("Deferred tools: StartJob"));
        assert!(Description.contains("available without searching: web_search"));
        assert!(!Description.contains("image_generation"));
        assert!(Visible.iter().all(|Tool| Tool.Name != "StartJob"));
        let Validator = jsonschema::validator_for(&Search.OutputSchema).unwrap();
        for Query in ["select:StartJob", "background job"] {
            let Call = ToolCall {
                Id: "Search".into(),
                Name: SearchTool.into(),
                Arguments: json!({"Query":Query}),
            };
            let Result = DeferredTools::Search(&Snapshot, &Call).unwrap();
            assert!(Validator.is_valid(&Result.Content), "{Query}");
            assert_eq!(Result.Content["Tools"][0]["Name"], "StartJob");
        }
    }
}
