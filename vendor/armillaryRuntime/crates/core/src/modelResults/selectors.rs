//! Frozen selector configuration and neutral, non-executable candidate input.
use crate::{Fault, Result, SessionContext, gateway::selection::modelKey};
use armillaryProtocol::*;
use serde_json::json;
use std::collections::BTreeMap;

/// Private sampling identity; never an ordinary conversation turn or tool grant.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SelectorSampling {
    pub id: String,
    pub parentId: String,
    pub generationTokens: u64,
    pub owner: GatewayCallOwner,
    pub selector: ModelSelectorSnapshot,
    pub tokens: u64,
    pub deadlineUnixMs: u64,
}

pub fn frozen(snapshot: &SessionSnapshot) -> Result<Option<ModelSelectorSnapshot>> {
    if !matches!(
        snapshot
            .binding
            .recipe
            .as_ref()
            .and_then(|recipe| recipe.candidateSelection.as_ref()),
        Some(ModelCandidateSelection::Model(_))
    ) {
        return Ok(None);
    }
    let mut scope = snapshot.clone();
    scope.agentDefinitions = None;
    scope.modelBindings = None;
    scope.gatewayRoutes = None;
    validate(&scope)?;
    let key = modelKey(&VersionRef {
        id: snapshot.binding.id.clone(),
        revision: snapshot.binding.revision,
    });
    Ok(Some(
        snapshot
            .modelSelectors
            .as_ref()
            .and_then(|selectors| selectors.get(&key))
            .ok_or_else(|| invalid("Model selector is not frozen"))?
            .clone(),
    ))
}

/// Keep the selector's full configured allowance free before reserving generation.
/// Recovery supplies its existing reservation instead of calling this planner again.
pub fn generationAllowance(
    snapshot: &SessionSnapshot,
    available: u64,
    perCall: u64,
) -> Result<u64> {
    let selector = frozen(snapshot)?.map_or(0, |selector| selector.model.binding.maxOutputTokens);
    let generation = available
        .saturating_sub(selector)
        .min(perCall)
        .min(snapshot.binding.maxOutputTokens);
    if generation == 0 {
        return Err(Fault::new(
            "budget.output",
            "Execution cannot reserve generation and its configured selector",
        ));
    }
    Ok(generation)
}

fn invalid(message: &str) -> Fault {
    Fault::new("model.selector", message)
}
pub fn sources(snapshot: &SessionSnapshot) -> Result<BTreeMap<String, ModelBinding>> {
    let mut bindings = vec![&snapshot.binding];
    bindings.extend(
        snapshot
            .modelBindings
            .iter()
            .flat_map(|selectors| selectors.values())
            .map(|selector| &selector.binding),
    );
    bindings.extend(
        snapshot
            .agentDefinitions
            .iter()
            .flat_map(|definitions| definitions.values())
            .map(|agent| &agent.model.binding),
    );
    for route in snapshot
        .gatewayRoutes
        .iter()
        .flat_map(|routes| routes.values())
    {
        for target in &route.targets {
            if let GatewayFrozenTarget::Model(model) = target {
                bindings.push(&model.model.binding);
            }
        }
    }
    let mut result = BTreeMap::new();
    for binding in bindings {
        let key = modelKey(&VersionRef {
            id: binding.id.clone(),
            revision: binding.revision,
        });
        if result
            .insert(key, binding.clone())
            .is_some_and(|old| old != *binding)
        {
            return Err(invalid(
                "One frozen model reference has different definitions",
            ));
        }
    }
    Ok(result)
}
pub fn validate(snapshot: &SessionSnapshot) -> Result<()> {
    if snapshot
        .modelSelectors
        .as_ref()
        .is_some_and(|selectors| selectors.len() > 128)
    {
        return Err(invalid("Selector snapshot closure exceeds its size limit"));
    }
    for (key, binding) in sources(snapshot)? {
        if let Some(ModelCandidateSelection::Model(policy)) = binding
            .recipe
            .as_ref()
            .and_then(|recipe| recipe.candidateSelection.as_ref())
        {
            let selector = snapshot
                .modelSelectors
                .as_ref()
                .and_then(|selectors| selectors.get(&key))
                .ok_or_else(|| invalid("Model selector is not frozen"))?;
            if selector.sourceBinding
                != (VersionRef {
                    id: binding.id.clone(),
                    revision: binding.revision,
                })
                || selector.model.binding.id != policy.binding.id
                || selector.model.binding.revision != policy.binding.revision
                || selector.model.binding.instance
                    != (VersionRef {
                        id: selector.model.instance.id.clone(),
                        revision: selector.model.instance.revision,
                    })
                || selector.prompt.reference != policy.prompt
                || selector.prompt.sha256 != crate::digest(selector.prompt.content.as_bytes())
            {
                return Err(invalid(
                    "Selector model, instance or external prompt differs from its frozen reference",
                ));
            }
            let recipe = selector.model.binding.recipe.as_ref().ok_or_else(|| {
                invalid("Selector requires an explicit single-result model Recipe")
            })?;
            if !crate::singleMessageProfile(&recipe.profile) || recipe.candidateSelection.is_some()
            {
                return Err(invalid(
                    "Selectors cannot select recursively or request another result profile",
                ));
            }
        }
    }
    Ok(())
}
/// Called only with an already frozen source context. No tools, memory retrieval,
/// secondary routes or Run overrides are inherited by the selector call.
pub fn context(source: &SessionContext) -> Result<SessionContext> {
    if !matches!(
        source
            .snapshot
            .binding
            .recipe
            .as_ref()
            .and_then(|recipe| recipe.candidateSelection.as_ref()),
        Some(ModelCandidateSelection::Model(_))
    ) {
        return Err(invalid(
            "This model Recipe does not authorize a model selector",
        ));
    }
    let mut selectedScope = source.snapshot.clone();
    selectedScope.agentDefinitions = None;
    selectedScope.modelBindings = None;
    selectedScope.gatewayRoutes = None;
    validate(&selectedScope)?;
    let key = modelKey(&VersionRef {
        id: source.snapshot.binding.id.clone(),
        revision: source.snapshot.binding.revision,
    });
    let selector = source
        .snapshot
        .modelSelectors
        .as_ref()
        .and_then(|selectors| selectors.get(&key))
        .ok_or_else(|| invalid("Selected model has no frozen selector"))?;
    let mut context = source.clone();
    context.gatewaySelection = None;
    context.modelControls = None;
    context.modelTools = crate::nativeTools::ModelToolMode::Disabled;
    let snapshot = &mut context.snapshot;
    snapshot.binding = selector.model.binding.clone();
    snapshot.instance = selector.model.instance.clone();
    snapshot.recipe.modelBinding = Some(VersionRef {
        id: snapshot.binding.id.clone(),
        revision: snapshot.binding.revision,
    });
    snapshot.recipe.modelRoute = None;
    snapshot.recipe.modelRoutes = None;
    snapshot.recipe.permissions.allowedTools.clear();
    snapshot.recipe.permissions.nativeTools = None;
    snapshot.recipe.permissions.requireApproval.clear();
    snapshot.toolDefinitions.clear();
    snapshot.prompts = BTreeMap::from([("system".into(), selector.prompt.clone())]);
    let reference = VersionRef {
        id: snapshot.binding.id.clone(),
        revision: snapshot.binding.revision,
    };
    let key = modelKey(&reference);
    let route = source
        .snapshot
        .gatewayRoutes
        .as_ref()
        .and_then(|routes| routes.get(&key))
        .ok_or_else(|| invalid("Selector model requires a configured route"))?;
    if !route.targets.iter().all(|target| matches!(target, GatewayFrozenTarget::Model(model) if model.model == selector.model)) {
        return Err(invalid("Selector route candidates must match its frozen model"));
    }
    snapshot.gatewayRoutes = Some(BTreeMap::from([(key, route.clone())]));
    snapshot.modelSelectors = None;
    snapshot.modelBindings = None;
    snapshot.agentDefinitions = None;
    snapshot.skillDefinitions = None;
    snapshot.capabilityBindings = None;
    snapshot.workflowDefinitions = None;
    snapshot.memoryContext = None;
    snapshot.sourceMemoryContext = None;
    snapshot.sourceMemoryExecution = None;
    snapshot.sourceMemoryContributions = None;
    snapshot.memorySpaces = None;
    snapshot.memoryArchives = None;
    snapshot.research = None;
    Ok(context)
}
pub fn input(history: &[Message], result: &ModelCandidatesResult) -> Result<Message> {
    // Candidate tool calls remain JSON data inside a user message; they never
    // become the selector's tool declarations or executable assistant messages.
    let history: Vec<_> = history
        .iter()
        .map(|message| json!({"role":message.role,"blocks":message.blocks}))
        .collect();
    let candidates: Vec<_> = result
        .candidates
        .iter()
        .map(|candidate| json!({"id":candidate.id,"index":candidate.index,"blocks":candidate.message.blocks}))
        .collect();
    let text = crate::stableJson::toString(
        &json!({"history":history,"resultId":result.id,"candidates":candidates}),
    )
    .map_err(|_| invalid("Cannot encode selector input"))?;
    if text.len() > crate::native::MAX_PAYLOAD {
        return Err(invalid("Selector input exceeds its size limit"));
    }
    Ok(crate::textMessage("user", text))
}
pub fn selectedId(output: &crate::ModelOutput, result: &ModelCandidatesResult) -> Result<String> {
    if output.message.role != "assistant"
        || output
            .message
            .blocks
            .iter()
            .any(|block| !["text", "reasoning"].contains(&block.kind.as_str()))
    {
        return Err(invalid(
            "Selector must return a text selection without tools or media",
        ));
    }
    let text: String = output
        .message
        .blocks
        .iter()
        .filter(|block| block.kind == "text")
        .filter_map(|block| block.text.as_deref())
        .collect();
    if text.len() > crate::limits::SELECTOR_TEXT_BYTES {
        return Err(invalid("Selector answer exceeds its size limit"));
    }
    let value: serde_json::Value = serde_json::from_str(&text)
        .map_err(|_| invalid("Selector answer must be a JSON candidateId object"))?;
    let object = value
        .as_object()
        .filter(|object| object.len() == 1)
        .ok_or_else(|| invalid("Selector answer must contain only candidateId"))?;
    let id = object
        .get("candidateId")
        .and_then(|value| value.as_str())
        .ok_or_else(|| invalid("Selector answer has no candidateId"))?;
    if !result.candidates.iter().any(|candidate| candidate.id == id) {
        return Err(invalid("Selector chose an absent candidate"));
    }
    Ok(id.into())
}
