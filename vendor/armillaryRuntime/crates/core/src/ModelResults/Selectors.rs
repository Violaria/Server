//! Frozen selector configuration and neutral, non-executable candidate input.
use crate::{Fault, Gateway::Selection::ModelKey, Result, SessionContext};
use ArmillaryProtocol::*;
use serde_json::json;
use std::collections::BTreeMap;

/// Private sampling identity; never an ordinary conversation turn or tool grant.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SelectorSampling {
    pub Id: String,
    pub ParentId: String,
    pub GenerationTokens: u64,
    pub Owner: GatewayCallOwner,
    pub Selector: ModelSelectorSnapshot,
    pub Tokens: u64,
    pub DeadlineUnixMs: u64,
}

pub fn Frozen(Snapshot: &SessionSnapshot) -> Result<Option<ModelSelectorSnapshot>> {
    if !matches!(
        Snapshot
            .Binding
            .Recipe
            .as_ref()
            .and_then(|Recipe| Recipe.CandidateSelection.as_ref()),
        Some(ModelCandidateSelection::Model(_))
    ) {
        return Ok(None);
    }
    let mut Scope = Snapshot.clone();
    Scope.AgentDefinitions = None;
    Scope.ModelBindings = None;
    Scope.GatewayRoutes = None;
    Validate(&Scope)?;
    let Key = ModelKey(&VersionRef {
        Id: Snapshot.Binding.Id.clone(),
        Revision: Snapshot.Binding.Revision,
    });
    Ok(Some(
        Snapshot
            .ModelSelectors
            .as_ref()
            .and_then(|Selectors| Selectors.get(&Key))
            .ok_or_else(|| Invalid("Model selector is not frozen"))?
            .clone(),
    ))
}

/// Keep the selector's full configured allowance free before reserving generation.
/// Recovery supplies its existing reservation instead of calling this planner again.
pub fn GenerationAllowance(
    Snapshot: &SessionSnapshot,
    Available: u64,
    PerCall: u64,
) -> Result<u64> {
    let Selector = Frozen(Snapshot)?.map_or(0, |Selector| Selector.Model.Binding.MaxOutputTokens);
    let Generation = Available
        .saturating_sub(Selector)
        .min(PerCall)
        .min(Snapshot.Binding.MaxOutputTokens);
    if Generation == 0 {
        return Err(Fault::New(
            "Budget.Output",
            "Execution cannot reserve generation and its configured selector",
        ));
    }
    Ok(Generation)
}

fn Invalid(Message: &str) -> Fault {
    Fault::New("Model.Selector", Message)
}
pub fn Sources(Snapshot: &SessionSnapshot) -> Result<BTreeMap<String, ModelBinding>> {
    let mut Bindings = vec![&Snapshot.Binding];
    Bindings.extend(
        Snapshot
            .ModelBindings
            .iter()
            .flat_map(|Selectors| Selectors.values())
            .map(|Selector| &Selector.Binding),
    );
    Bindings.extend(
        Snapshot
            .AgentDefinitions
            .iter()
            .flat_map(|Definitions| Definitions.values())
            .map(|Agent| &Agent.Model.Binding),
    );
    for Route in Snapshot
        .GatewayRoutes
        .iter()
        .flat_map(|Routes| Routes.values())
    {
        for Target in &Route.Targets {
            if let GatewayFrozenTarget::Model(Model) = Target {
                Bindings.push(&Model.Model.Binding);
            }
        }
    }
    let mut Result = BTreeMap::new();
    for Binding in Bindings {
        let Key = ModelKey(&VersionRef {
            Id: Binding.Id.clone(),
            Revision: Binding.Revision,
        });
        if Result
            .insert(Key, Binding.clone())
            .is_some_and(|Old| Old != *Binding)
        {
            return Err(Invalid(
                "One frozen model reference has different definitions",
            ));
        }
    }
    Ok(Result)
}
pub fn Validate(Snapshot: &SessionSnapshot) -> Result<()> {
    if Snapshot
        .ModelSelectors
        .as_ref()
        .is_some_and(|Selectors| Selectors.len() > 128)
    {
        return Err(Invalid("Selector snapshot closure exceeds its size limit"));
    }
    for (Key, Binding) in Sources(Snapshot)? {
        if let Some(ModelCandidateSelection::Model(Policy)) = Binding
            .Recipe
            .as_ref()
            .and_then(|Recipe| Recipe.CandidateSelection.as_ref())
        {
            let Selector = Snapshot
                .ModelSelectors
                .as_ref()
                .and_then(|Selectors| Selectors.get(&Key))
                .ok_or_else(|| Invalid("Model selector is not frozen"))?;
            if Selector.SourceBinding
                != (VersionRef {
                    Id: Binding.Id.clone(),
                    Revision: Binding.Revision,
                })
                || Selector.Model.Binding.Id != Policy.Binding.Id
                || Selector.Model.Binding.Revision != Policy.Binding.Revision
                || Selector.Model.Binding.Instance
                    != (VersionRef {
                        Id: Selector.Model.Instance.Id.clone(),
                        Revision: Selector.Model.Instance.Revision,
                    })
                || Selector.Prompt.Reference != Policy.Prompt
                || Selector.Prompt.Sha256 != crate::Digest(Selector.Prompt.Content.as_bytes())
            {
                return Err(Invalid(
                    "Selector model, instance or external prompt differs from its frozen reference",
                ));
            }
            let Recipe = Selector.Model.Binding.Recipe.as_ref().ok_or_else(|| {
                Invalid("Selector requires an explicit single-result model Recipe")
            })?;
            if !crate::SingleMessageProfile(&Recipe.Profile) || Recipe.CandidateSelection.is_some()
            {
                return Err(Invalid(
                    "Selectors cannot select recursively or request another result profile",
                ));
            }
        }
    }
    Ok(())
}
/// Called only with an already frozen source context. No tools, memory retrieval,
/// secondary routes or Run overrides are inherited by the selector call.
pub fn Context(Source: &SessionContext) -> Result<SessionContext> {
    if !matches!(
        Source
            .Snapshot
            .Binding
            .Recipe
            .as_ref()
            .and_then(|Recipe| Recipe.CandidateSelection.as_ref()),
        Some(ModelCandidateSelection::Model(_))
    ) {
        return Err(Invalid(
            "This model Recipe does not authorize a model selector",
        ));
    }
    let mut SelectedScope = Source.Snapshot.clone();
    SelectedScope.AgentDefinitions = None;
    SelectedScope.ModelBindings = None;
    SelectedScope.GatewayRoutes = None;
    Validate(&SelectedScope)?;
    let Key = ModelKey(&VersionRef {
        Id: Source.Snapshot.Binding.Id.clone(),
        Revision: Source.Snapshot.Binding.Revision,
    });
    let Selector = Source
        .Snapshot
        .ModelSelectors
        .as_ref()
        .and_then(|Selectors| Selectors.get(&Key))
        .ok_or_else(|| Invalid("Selected model has no frozen selector"))?;
    let mut Context = Source.clone();
    Context.GatewaySelection = None;
    Context.ModelControls = None;
    Context.ModelTools = crate::NativeTools::ModelToolMode::Disabled;
    let Snapshot = &mut Context.Snapshot;
    Snapshot.Binding = Selector.Model.Binding.clone();
    Snapshot.Instance = Selector.Model.Instance.clone();
    Snapshot.Recipe.ModelBinding = Some(VersionRef {
        Id: Snapshot.Binding.Id.clone(),
        Revision: Snapshot.Binding.Revision,
    });
    Snapshot.Recipe.ModelRoute = None;
    Snapshot.Recipe.ModelRoutes = None;
    Snapshot.Recipe.Permissions.AllowedTools.clear();
    Snapshot.Recipe.Permissions.NativeTools = None;
    Snapshot.Recipe.Permissions.RequireApproval.clear();
    Snapshot.ToolDefinitions.clear();
    Snapshot.Prompts = BTreeMap::from([("System".into(), Selector.Prompt.clone())]);
    let Reference = VersionRef {
        Id: Snapshot.Binding.Id.clone(),
        Revision: Snapshot.Binding.Revision,
    };
    let Key = ModelKey(&Reference);
    let Route = Source
        .Snapshot
        .GatewayRoutes
        .as_ref()
        .and_then(|Routes| Routes.get(&Key))
        .ok_or_else(|| Invalid("Selector model requires a configured route"))?;
    if !Route.Targets.iter().all(|Target| matches!(Target, GatewayFrozenTarget::Model(Model) if Model.Model == Selector.Model)) {
        return Err(Invalid("Selector route candidates must match its frozen model"));
    }
    Snapshot.GatewayRoutes = Some(BTreeMap::from([(Key, Route.clone())]));
    Snapshot.ModelSelectors = None;
    Snapshot.ModelBindings = None;
    Snapshot.AgentDefinitions = None;
    Snapshot.SkillDefinitions = None;
    Snapshot.CapabilityBindings = None;
    Snapshot.WorkflowDefinitions = None;
    Snapshot.MemoryContext = None;
    Snapshot.SourceMemoryContext = None;
    Snapshot.SourceMemoryExecution = None;
    Snapshot.SourceMemoryContributions = None;
    Snapshot.MemorySpaces = None;
    Snapshot.MemoryArchives = None;
    Snapshot.Research = None;
    Ok(Context)
}
pub fn Input(History: &[Message], Result: &ModelCandidatesResult) -> Result<Message> {
    // Candidate tool calls remain JSON data inside a user message; they never
    // become the selector's tool declarations or executable assistant messages.
    let History: Vec<_> = History
        .iter()
        .map(|Message| json!({"Role":Message.Role,"Blocks":Message.Blocks}))
        .collect();
    let Candidates: Vec<_> = Result
        .Candidates
        .iter()
        .map(|Candidate| json!({"Id":Candidate.Id,"Index":Candidate.Index,"Blocks":Candidate.Message.Blocks}))
        .collect();
    let Text = crate::StableJson::ToString(
        &json!({"History":History,"ResultId":Result.Id,"Candidates":Candidates}),
    )
    .map_err(|_| Invalid("Cannot encode selector input"))?;
    if Text.len() > crate::Native::MaxPayload {
        return Err(Invalid("Selector input exceeds its size limit"));
    }
    Ok(crate::TextMessage("User", Text))
}
pub fn SelectedId(Output: &crate::ModelOutput, Result: &ModelCandidatesResult) -> Result<String> {
    if Output.Message.Role != "Assistant"
        || Output
            .Message
            .Blocks
            .iter()
            .any(|Block| !["Text", "Reasoning"].contains(&Block.Kind.as_str()))
    {
        return Err(Invalid(
            "Selector must return a text selection without tools or media",
        ));
    }
    let Text: String = Output
        .Message
        .Blocks
        .iter()
        .filter(|Block| Block.Kind == "Text")
        .filter_map(|Block| Block.Text.as_deref())
        .collect();
    if Text.len() > crate::Limits::SelectorTextBytes {
        return Err(Invalid("Selector answer exceeds its size limit"));
    }
    let Value: serde_json::Value = serde_json::from_str(&Text)
        .map_err(|_| Invalid("Selector answer must be a JSON CandidateId object"))?;
    let Object = Value
        .as_object()
        .filter(|Object| Object.len() == 1)
        .ok_or_else(|| Invalid("Selector answer must contain only CandidateId"))?;
    let Id = Object
        .get("CandidateId")
        .and_then(|Value| Value.as_str())
        .ok_or_else(|| Invalid("Selector answer has no CandidateId"))?;
    if !Result.Candidates.iter().any(|Candidate| Candidate.Id == Id) {
        return Err(Invalid("Selector chose an absent candidate"));
    }
    Ok(Id.into())
}
