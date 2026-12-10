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

pub const SEARCH: &str = "ToolSearch";
/// Definitions one search by words returns.
const FOUND: usize = 8;

/// The deferred tools of a Session that pins ToolSearch; otherwise none.
fn deferred(snapshot: &SessionSnapshot) -> BTreeSet<&str> {
    let pinned = |name: &str| {
        snapshot
            .toolDefinitions
            .iter()
            .any(|tool| tool.name == name)
    };
    if !pinned(SEARCH) {
        return BTreeSet::new();
    }
    snapshot
        .recipe
        .permissions
        .deferredTools
        .iter()
        .flatten()
        .map(String::as_str)
        .filter(|name| *name != SEARCH && pinned(name))
        .collect()
}

/// The definitions a request with `messages` carries.
pub fn visible<'a>(snapshot: &'a SessionSnapshot, messages: &[Message]) -> Cow<'a, [ToolSpec]> {
    let deferred = deferred(snapshot);
    if deferred.is_empty() {
        return Cow::Borrowed(&snapshot.toolDefinitions);
    }
    let found: BTreeSet<&str> = messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.toolResult.as_ref())
        .filter(|result| result.name == SEARCH && !result.isError)
        .filter_map(|result| result.content["tools"].as_array())
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    let names = deferred.iter().copied().collect::<Vec<_>>().join(", ");
    Cow::Owned(
        snapshot
            .toolDefinitions
            .iter()
            .filter(|tool| {
                !deferred.contains(tool.name.as_str()) || found.contains(tool.name.as_str())
            })
            .map(|tool| {
                let mut tool = tool.clone();
                if tool.name == SEARCH {
                    tool.description = format!("{}\nDeferred tools: {names}", tool.description);
                }
                tool
            })
            .collect(),
    )
}

/// Answers a ToolSearch call from the definitions the Session pins.
pub fn search(snapshot: &SessionSnapshot, call: &ToolCall) -> Result<ToolResult> {
    let query = call.arguments["query"]
        .as_str()
        .map(str::trim)
        .filter(|query| !query.is_empty())
        .ok_or_else(|| Fault::new("tool.invalidArguments", "ToolSearch takes a query"))?;
    let found: Vec<&ToolSpec> = if let Some(names) = query.strip_prefix("select:") {
        let names: Vec<_> = names.split(',').map(str::trim).collect();
        snapshot
            .toolDefinitions
            .iter()
            .filter(|tool| names.contains(&tool.name.as_str()))
            .collect()
    } else {
        let deferred = deferred(snapshot);
        let words: Vec<String> = query.split_whitespace().map(str::to_lowercase).collect();
        let mut ranked: Vec<(usize, &ToolSpec)> = snapshot
            .toolDefinitions
            .iter()
            .filter(|tool| deferred.contains(tool.name.as_str()))
            .map(|tool| {
                let name = tool.name.to_lowercase();
                let description = tool.description.to_lowercase();
                let score = words
                    .iter()
                    .map(|word| {
                        3 * usize::from(name.contains(word))
                            + usize::from(description.contains(word))
                    })
                    .sum();
                (score, tool)
            })
            .filter(|(score, _)| *score > 0)
            .collect();
        ranked.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
        ranked
            .into_iter()
            .take(FOUND)
            .map(|(_, tool)| tool)
            .collect()
    };
    // The next request carries the definitions themselves.
    let tools: Vec<_> = found
        .into_iter()
        .map(|tool| json!({"name":tool.name,"description":tool.description}))
        .collect();
    Ok(ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: json!({"tools":tools}),
        isError: false,
        artifacts: vec![],
        receipt: None,
    })
}
