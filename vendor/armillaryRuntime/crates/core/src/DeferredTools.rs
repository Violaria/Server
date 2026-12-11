//! Tools whose definitions a request leaves out until ToolSearch finds them.
//!
//! The messages of a request decide what it carries, so a request that is
//! repeated or recovered carries the same definitions, and a compaction that
//! drops a search result defers its tools again.
use crate::{Fault, Result, ToolCall, ToolResult, ToolSpec};
use ArmillaryProtocol::{Message, SessionSnapshot};
use serde_json::json;
use std::borrow::Cow;
use std::collections::BTreeSet;

pub const SearchTool: &str = "ToolSearch";
/// Definitions one search by words returns.
const FoundLimit: usize = 8;

/// The deferred tools of a Session that pins ToolSearch; otherwise none.
fn Deferred(Snapshot: &SessionSnapshot) -> BTreeSet<&str> {
    let Pinned = |Name: &str| {
        Snapshot
            .ToolDefinitions
            .iter()
            .any(|Tool| Tool.Name == Name)
    };
    if !Pinned(SearchTool) {
        return BTreeSet::new();
    }
    Snapshot
        .Recipe
        .Permissions
        .DeferredTools
        .iter()
        .flatten()
        .map(String::as_str)
        .filter(|Name| *Name != SearchTool && Pinned(Name))
        .collect()
}

/// The definitions a request with `messages` carries: the pinned tools in their
/// order, then the found tools in the order searches first named them, so a
/// search adds definitions after the earlier ones and moves none of them.
pub fn Visible<'a>(Snapshot: &'a SessionSnapshot, Messages: &[Message]) -> Cow<'a, [ToolSpec]> {
    let Deferred = Deferred(Snapshot);
    if Deferred.is_empty() {
        return Cow::Borrowed(&Snapshot.ToolDefinitions);
    }
    let mut Found: Vec<&str> = Vec::new();
    for Name in Messages
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| Block.ToolResult.as_ref())
        .filter(|Result| Result.Name == SearchTool && !Result.IsError)
        .filter_map(|Result| Result.Content["Tools"].as_array())
        .flatten()
        .filter_map(|Tool| Tool["Name"].as_str())
    {
        if Deferred.contains(Name) && !Found.contains(&Name) {
            Found.push(Name);
        }
    }
    let mut Names = format!(
        "Deferred tools: {}",
        Deferred.iter().copied().collect::<Vec<_>>().join(", ")
    );
    // Provider tools the Recipe grants for this model are sent with every request.
    let Provider: BTreeSet<&str> = Snapshot
        .Recipe
        .Permissions
        .NativeTools
        .iter()
        .flatten()
        .filter(|Permission| Permission.Driver == Snapshot.Instance.Driver)
        .map(|Permission| Permission.Tool.as_str())
        .collect();
    if !Provider.is_empty() {
        Names = format!(
            "{Names}\nProvider tools, available without searching: {}",
            Provider.into_iter().collect::<Vec<_>>().join(", ")
        );
    }
    let Pinned = Snapshot
        .ToolDefinitions
        .iter()
        .filter(|Tool| !Deferred.contains(Tool.Name.as_str()));
    let Named = Found.iter().filter_map(|Name| {
        Snapshot
            .ToolDefinitions
            .iter()
            .find(|Tool| Tool.Name == *Name)
    });
    Cow::Owned(
        Pinned
            .chain(Named)
            .map(|Tool| {
                let mut Tool = Tool.clone();
                if Tool.Name == SearchTool {
                    Tool.Description = format!("{}\n{Names}", Tool.Description);
                }
                Tool
            })
            .collect(),
    )
}

/// Answers a ToolSearch call from the definitions the Session pins.
pub fn Search(Snapshot: &SessionSnapshot, Call: &ToolCall) -> Result<ToolResult> {
    let Query = Call.Arguments["Query"]
        .as_str()
        .map(str::trim)
        .filter(|Query| !Query.is_empty())
        .ok_or_else(|| Fault::New("Tool.InvalidArguments", "ToolSearch takes a query"))?;
    let Found: Vec<&ToolSpec> = if let Some(Names) = Query.strip_prefix("select:") {
        let Names: Vec<_> = Names.split(',').map(str::trim).collect();
        Snapshot
            .ToolDefinitions
            .iter()
            .filter(|Tool| Names.contains(&Tool.Name.as_str()))
            .collect()
    } else {
        let Deferred = Deferred(Snapshot);
        let Words: Vec<String> = Query.split_whitespace().map(str::to_lowercase).collect();
        let mut Ranked: Vec<(usize, &ToolSpec)> = Snapshot
            .ToolDefinitions
            .iter()
            .filter(|Tool| Deferred.contains(Tool.Name.as_str()))
            .map(|Tool| {
                let Name = Tool.Name.to_lowercase();
                let Description = Tool.Description.to_lowercase();
                let Score = Words
                    .iter()
                    .map(|Word| {
                        3 * usize::from(Name.contains(Word))
                            + usize::from(Description.contains(Word))
                    })
                    .sum();
                (Score, Tool)
            })
            .filter(|(Score, _)| *Score > 0)
            .collect();
        Ranked.sort_by_key(|(Score, _)| std::cmp::Reverse(*Score));
        Ranked
            .into_iter()
            .take(FoundLimit)
            .map(|(_, Tool)| Tool)
            .collect()
    };
    // The next request carries the definitions themselves.
    let Tools: Vec<_> = Found
        .into_iter()
        .map(|Tool| json!({"Name":Tool.Name,"Description":Tool.Description}))
        .collect();
    Ok(ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({"Tools":Tools}),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
    })
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn Tool(Name: &str) -> serde_json::Value {
        json!({"Name":Name,"Attributes":crate::ToolAttributePolicy::Plain(Name),"Description":Name,"InputSchema":{"type":"object"},"OutputSchema":{},"SideEffect":"None","ImplementationDigest":"Fixture"})
    }
    fn Searched(Names: &[&str]) -> Message {
        let mut Message = crate::TextMessage("Tool", "");
        Message.Blocks[0].Kind = "ToolResult".into();
        Message.Blocks[0].Text = None;
        Message.Blocks[0].ToolResult = Some(ToolResult {
            Skill: None,
            CallId: crate::Id(),
            Name: SearchTool.into(),
            Content: json!({"Tools":Names.iter().map(|Name| json!({"Name":Name,"Description":Name})).collect::<Vec<_>>()}),
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
        });
        Message
    }
    #[test]
    fn FoundToolsFollowPinnedToolsInTheOrderTheyWereFound() {
        let Snapshot: SessionSnapshot = serde_json::from_value(json!({
            "Recipe":{"Id":"r","Revision":1,"ModelBinding":{"Id":"b","Revision":1},"Prompts":{},"Permissions":{"AllowedTools":["Read","ToolSearch","Alpha","Beta","Gamma"],"RequireApproval":[],"DeferredTools":["Alpha","Beta","Gamma"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":256,"TimeoutSeconds":10}},
            "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i","Revision":1},"ProviderModel":"opaque","ContextTokens":256,"MaxOutputTokens":64,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
            "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://localhost","ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{}},"Prompts":{},
            "ToolDefinitions":[Tool("Alpha"),Tool("Read"),Tool("Beta"),Tool(SearchTool),Tool("Gamma")]
        }))
        .unwrap();
        let Names = |Messages: &[Message]| {
            Visible(&Snapshot, Messages)
                .iter()
                .map(|Tool| Tool.Name.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(Names(&[]), ["Read", SearchTool]);
        let First = [Searched(&["Gamma"])];
        assert_eq!(Names(&First), ["Read", SearchTool, "Gamma"]);
        let Second = [Searched(&["Gamma"]), Searched(&["Alpha", "Gamma", "Read"])];
        assert_eq!(Names(&Second), ["Read", SearchTool, "Gamma", "Alpha"]);
    }
}
