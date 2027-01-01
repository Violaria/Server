//! Context policy is independent of the selected tokenizer and transport.
use crate::{Fault, Id, Inference::ModelRequest, Result, SessionContext};
use ArmillaryProtocol::{
    ContextInputComposition, ContextMeasurement, GatewayTargetIdentity, ModelBinding, VersionRef,
};
use std::collections::BTreeMap;

pub const InputCompositionEvent: &str = "Extension.Context.InputComposition";

/// Sizes of the logical input passed to the model compiler, without native framing.
pub fn InputComposition(
    Request: ModelRequest<'_>,
    RequestId: &str,
) -> Result<ContextInputComposition> {
    let mut Record = ContextInputComposition {
        RequestId: RequestId.into(),
        SystemBytes: SystemBytes(Request.Context),
        MessageBytes: 0,
        ToolExchangeBytes: 0,
        ToolDefinitionBytes: 0,
        ToolBytes: None,
    };
    for Block in Request.Messages.iter().flat_map(|Message| &Message.Blocks) {
        Record.MessageBytes += Block.Text.as_deref().map_or(0, str::len) as u64;
        if let Some(Call) = &Block.ToolCall {
            Record.ToolExchangeBytes += JsonBytes(&Call.Arguments)?;
        }
        if let Some(Result) = &Block.ToolResult {
            Record.ToolExchangeBytes += JsonBytes(&Result.Content)?;
        }
    }
    let mut Tools = BTreeMap::new();
    for Tool in Request.Tools {
        let Bytes =
            (Tool.Name.len() + Tool.Description.len()) as u64 + JsonBytes(&Tool.InputSchema)?;
        Record.ToolDefinitionBytes += Bytes;
        *Tools.entry(Tool.Name.clone()).or_insert(0) += Bytes;
    }
    Record.ToolBytes = Some(Tools);
    Ok(Record)
}

/// The system text a request sends: the system prompt, then the memory
/// guidance of a Session that carries recalled or source memory, joined as
/// the drivers join them.
fn SystemBytes(Context: &SessionContext) -> u64 {
    let Snapshot = &Context.Snapshot;
    let Guidance = [
        crate::Memory::Bound(Snapshot)
            .then(|| Snapshot.Prompts.get("Memory"))
            .flatten(),
        Snapshot
            .SourceMemoryContext
            .as_ref()
            .and_then(|_| Snapshot.Prompts.get("SourceMemory")),
    ];
    let Inference = Context.Inference();
    let Parts: Vec<&str> = Inference
        .System()
        .into_iter()
        .chain(
            Guidance
                .into_iter()
                .flatten()
                .map(|Prompt| Prompt.Content.as_str()),
        )
        .collect();
    (Parts.iter().map(|Part| Part.len()).sum::<usize>() + 2 * Parts.len().saturating_sub(1)) as u64
}

fn JsonBytes(Value: &serde_json::Value) -> Result<u64> {
    serde_json::to_vec(Value)
        .map(|Encoded| Encoded.len() as u64)
        .map_err(|_| {
            Fault::New(
                "Model.ContextMeasurement",
                "Cannot encode logical input for measurement",
            )
        })
}

/// Output tokens one sequence reserves in the context window: the
/// per-sequence reservation when the request samples several sequences, else
/// the whole output allowance.
pub fn ContextOutputTokens(Measurement: &ContextMeasurement) -> u64 {
    match Measurement.SequenceOutputTokens {
        Some(Explicit) => Explicit,
        // Without a separate sequence budget, reserve the output budget.
        None => Measurement.ReservedOutputTokens,
    }
}

pub fn Measurement(
    Binding: &ModelBinding,
    Source: &str,
    Input: u64,
    BackendWindow: Option<u64>,
    RemainingOutput: u64,
) -> Result<ContextMeasurement> {
    let Output = Binding.MaxOutputTokens.min(RemainingOutput);
    // A backend that reports no window of its own is bounded by the binding alone.
    let Window = BackendWindow.map_or(Binding.ContextTokens, |Reported| {
        Reported.min(Binding.ContextTokens)
    });
    if Output == 0 {
        return Err(Fault::New("Budget.Output", "No output budget remains"));
    }
    let Value = ContextMeasurement {
        SequenceOutputTokens: None,
        RequestId: Id(),
        Binding: VersionRef {
            Id: Binding.Id.clone(),
            Revision: Binding.Revision,
        },
        Source: Source.into(),
        InputTokens: Input,
        ReservedOutputTokens: Output,
        ConfiguredContextTokens: Binding.ContextTokens,
        EffectiveContextTokens: Window,
        RemainingInputTokens: Window.saturating_sub(Input).saturating_sub(Output),
        Fits: Input
            .checked_add(Output)
            .is_some_and(|Total| Total <= Window),
        Compaction: None,
    };
    ArmillaryProtocol::ValidateDocument("ContextMeasurement", &serde_json::json!(Value))
        .map_err(|_| Fault::New("Model.ContextMeasurement", "Invalid context measurement"))?;
    Ok(Value)
}

/// A reading and the exact request it describes.
#[derive(Clone)]
pub struct Reading {
    pub Target: GatewayTargetIdentity,
    pub EffectiveRequestDigest: String,
    pub Measurement: ContextMeasurement,
}
pub fn RequireFit(Value: &ContextMeasurement) -> Result<()> {
    if !Value.Fits {
        return Err(Fault::New(
            "Model.ContextLimit",
            "Input and reserved output exceed the effective model window",
        )
        .Param("Measurement", serde_json::json!(Value)));
    }
    Ok(())
}

/// Context windows apply to one sequence while budgets cover all returned candidates.
pub fn Sequences(
    mut Value: ContextMeasurement,
    PerSequence: u64,
    Aggregate: u64,
) -> Result<ContextMeasurement> {
    if PerSequence == 0 || PerSequence > Aggregate {
        return Err(Fault::New(
            "Model.ContextMeasurement",
            "Invalid sequence output reservation",
        ));
    }
    Value.SequenceOutputTokens = Some(PerSequence);
    Value.ReservedOutputTokens = Aggregate;
    Value.RemainingInputTokens = Value
        .EffectiveContextTokens
        .saturating_sub(Value.InputTokens)
        .saturating_sub(PerSequence);
    Value.Fits = Value
        .InputTokens
        .checked_add(PerSequence)
        .is_some_and(|Total| Total <= Value.EffectiveContextTokens);
    Ok(Value)
}

#[cfg(test)]
mod CompositionTests {
    use super::*;
    use crate::Control;
    use ArmillaryProtocol::{PromptSnapshot, SessionSnapshot};
    use serde_json::json;
    use std::sync::Arc;

    fn Prompt(Content: &str) -> PromptSnapshot {
        serde_json::from_value(json!({"Reference":{"Id":"Prompt","Revision":1},"Content":Content,"Sha256":"digest","Variables":{}})).unwrap()
    }

    #[test]
    fn CompositionCountsMemoryGuidanceAndEachTool() {
        let mut Snapshot: SessionSnapshot =
            serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
        Snapshot
            .Prompts
            .insert("System".into(), Prompt("system text"));
        Snapshot
            .Prompts
            .insert("Memory".into(), Prompt("memory guidance"));
        let mut Context = SessionContext {
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: "Session".into(),
            RunId: "Run".into(),
            WorkspaceId: "work".into(),
            WorktreeId: None,
            Snapshot,
            Control: Arc::new(Control::default()),
        };
        let Measure = |Context: &SessionContext| {
            InputComposition(
                ModelRequest {
                    Context,
                    Messages: &[],
                    Tools: &Context.Snapshot.ToolDefinitions,
                    RemainingTokens: 1,
                },
                "Request",
            )
            .unwrap()
        };
        // Memory guidance is sent only when the Recipe binds a memory archive.
        assert_eq!(Measure(&Context).SystemBytes, 11);
        Context.Snapshot.Recipe.SourceMemory = Some(
            serde_json::from_value(serde_json::json!({"Bindings":{"project":{
                "Archive":{"Id":"ProjectOriginals"},
                "Policy":{"Revision":1,"MaxRecordBytes":65536}}}}))
            .unwrap(),
        );
        let Record = Measure(&Context);
        assert_eq!(Record.SystemBytes, 11 + 2 + 15);
        let Tools = Record.ToolBytes.unwrap();
        assert_eq!(Tools.len(), Context.Snapshot.ToolDefinitions.len());
        assert_eq!(Tools.values().sum::<u64>(), Record.ToolDefinitionBytes);
        let Read = &Context.Snapshot.ToolDefinitions[0];
        assert_eq!(
            Tools[&Read.Name],
            (Read.Name.len()
                + Read.Description.len()
                + serde_json::to_vec(&Read.InputSchema).unwrap().len()) as u64
        );
    }
}
