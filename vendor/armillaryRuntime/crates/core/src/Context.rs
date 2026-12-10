//! Context policy is independent of the selected tokenizer and transport.
use crate::{Fault, Result, id, Inference::ModelRequest};
use ArmillaryProtocol::{ContextInputComposition, ContextMeasurement, ModelBinding, VersionRef};

pub const INPUT_COMPOSITION_EVENT: &str = "extension.context.inputComposition";

/// Sizes of the logical input passed to the model compiler, without native framing.
pub fn inputComposition(
    request: ModelRequest<'_>,
    requestId: &str,
) -> Result<ContextInputComposition> {
    let mut record = ContextInputComposition {
        requestId: requestId.into(),
        systemBytes: request.context.inference().system().map_or(0, str::len) as u64,
        messageBytes: 0,
        toolExchangeBytes: 0,
        toolDefinitionBytes: 0,
    };
    for block in request.messages.iter().flat_map(|message| &message.blocks) {
        record.messageBytes += block.text.as_deref().map_or(0, str::len) as u64;
        if let Some(call) = &block.toolCall {
            record.toolExchangeBytes += jsonBytes(&call.arguments)?;
        }
        if let Some(result) = &block.toolResult {
            record.toolExchangeBytes += jsonBytes(&result.content)?;
        }
    }
    for tool in request.tools {
        record.toolDefinitionBytes +=
            (tool.name.len() + tool.description.len()) as u64 + jsonBytes(&tool.inputSchema)?;
    }
    Ok(record)
}

fn jsonBytes(value: &serde_json::Value) -> Result<u64> {
    serde_json::to_vec(value)
        .map(|encoded| encoded.len() as u64)
        .map_err(|_| {
            Fault::new(
                "model.contextMeasurement",
                "Cannot encode logical input for measurement",
            )
        })
}

/// Output tokens one sequence reserves in the context window: the
/// per-sequence reservation when the request samples several sequences, else
/// the whole output allowance.
pub fn contextOutputTokens(measurement: &ContextMeasurement) -> u64 {
    measurement
        .sequenceOutputTokens
        .unwrap_or(measurement.reservedOutputTokens)
}

pub fn measurement(
    binding: &ModelBinding,
    source: &str,
    input: u64,
    backendWindow: Option<u64>,
    remainingOutput: u64,
) -> Result<ContextMeasurement> {
    let output = binding.maxOutputTokens.min(remainingOutput);
    // A backend that reports no window of its own is bounded by the binding alone.
    let window = backendWindow.map_or(binding.contextTokens, |reported| {
        reported.min(binding.contextTokens)
    });
    if output == 0 {
        return Err(Fault::new("budget.output", "No output budget remains"));
    }
    let value = ContextMeasurement {
        sequenceOutputTokens: None,
        requestId: id(),
        binding: VersionRef {
            id: binding.id.clone(),
            revision: binding.revision,
        },
        source: source.into(),
        inputTokens: input,
        reservedOutputTokens: output,
        configuredContextTokens: binding.contextTokens,
        effectiveContextTokens: window,
        remainingInputTokens: window.saturating_sub(input).saturating_sub(output),
        fits: input
            .checked_add(output)
            .is_some_and(|total| total <= window),
        compaction: None,
    };
    ArmillaryProtocol::ValidateDocument("ContextMeasurement", &serde_json::json!(value))
        .map_err(|_| Fault::new("model.contextMeasurement", "Invalid context measurement"))?;
    Ok(value)
}

pub fn requireFit(value: &ContextMeasurement) -> Result<()> {
    if !value.fits {
        return Err(Fault::new(
            "model.contextLimit",
            "Input and reserved output exceed the effective model window",
        )
        .param("measurement", serde_json::json!(value)));
    }
    Ok(())
}

/// Context windows apply to one sequence while budgets cover all returned candidates.
pub fn sequences(
    mut value: ContextMeasurement,
    perSequence: u64,
    aggregate: u64,
) -> Result<ContextMeasurement> {
    if perSequence == 0 || perSequence > aggregate {
        return Err(Fault::new(
            "model.contextMeasurement",
            "Invalid sequence output reservation",
        ));
    }
    value.sequenceOutputTokens = Some(perSequence);
    value.reservedOutputTokens = aggregate;
    value.remainingInputTokens = value
        .effectiveContextTokens
        .saturating_sub(value.inputTokens)
        .saturating_sub(perSequence);
    value.fits = value
        .inputTokens
        .checked_add(perSequence)
        .is_some_and(|total| total <= value.effectiveContextTokens);
    Ok(value)
}
