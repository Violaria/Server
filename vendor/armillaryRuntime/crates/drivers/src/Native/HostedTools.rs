//! Provider tools shared by every driver: declarations a binding makes under
//! the `nativeTools` profile, their grants, and the `nativeTool` block that
//! records one call and its result.
use super::*;
use ArmillaryCore::ModelControls::ControlValues;
use ArmillaryProtocol::{
    ContentBlock, GatewayUsage, GatewayUsageProvenance, GatewayUsageQuantity, ModelBinding,
    NativeToolActivity, NativeToolSource,
};
use std::collections::BTreeSet;

/// The profile under which a binding may declare provider tools.
pub(super) const PROFILE: &str = "nativeTools";
const DECLARATIONS: usize = 16;
const INPUT: usize = 4096;
const OUTPUT: usize = 8192;
const SOURCES: usize = 32;
const TITLE: usize = 512;
const URL: usize = 2048;

/// Removes the binding's `tools` from the resolved parameters and returns the
/// declarations this inference sends. `name` gives the stable name a
/// declaration is granted under, or nothing when the driver has no such tool.
/// Without a context (binding validation) every declaration is returned.
pub(super) fn declarations(
    parameters: &mut Value,
    binding: &ModelBinding,
    controls: Option<&ControlValues>,
    context: Option<&InferenceContext<'_>>,
    driver: &str,
    name: fn(&Value) -> Option<String>,
) -> Result<Vec<Value>> {
    let recipe = binding
        .recipe
        .as_ref()
        .ok_or_else(|| Fault::new("model.recipe", "Native models require a Recipe"))?;
    let compiled = ArmillaryCore::ModelControls::compile(recipe.controls.as_ref(), controls)?;
    if compiled.contains_key("tools") {
        return Err(Fault::new(
            "model.toolAuthority",
            "Native tool declarations cannot be changed by a control",
        ));
    }
    let Some(declared) = parameters
        .as_object_mut()
        .ok_or_else(|| Fault::new("model.parameter", "Native parameters must be an object"))?
        .remove("tools")
    else {
        return Ok(vec![]);
    };
    if recipe.profile != PROFILE {
        return Err(Fault::new(
            "model.parameterOwned",
            "Provider tools require the nativeTools profile",
        ));
    }
    let declared = declared
        .as_array()
        .filter(|items| items.len() <= DECLARATIONS)
        .ok_or_else(|| Fault::new("model.parameter", "Native tools must be a bounded array"))?;
    let mut names = BTreeSet::new();
    let mut tools = Vec::new();
    for tool in declared {
        let granted = name(tool).ok_or_else(|| {
            Fault::new(
                "model.profileUnsupported",
                "The driver has no such provider tool",
            )
        })?;
        if !names.insert(granted.clone()) {
            return Err(Fault::new(
                "model.parameter",
                "Duplicate native tool declaration",
            ));
        }
        tools.push((granted, tool.clone()));
    }
    let Some(context) = context else {
        return Ok(tools.into_iter().map(|(_, tool)| tool).collect());
    };
    // Summaries and selectors run without provider tools.
    if context.modelTools == ArmillaryCore::NativeTools::ModelToolMode::Disabled {
        return Ok(vec![]);
    }
    for (granted, _) in &tools {
        if !context.authorizesNativeTool(driver, &json!(granted)) {
            return Err(Fault::new(
                "model.toolAuthority",
                "Native tool is not authorized in this inference scope",
            )
            .param("tool", granted.as_str()));
        }
    }
    Ok(tools.into_iter().map(|(_, tool)| tool).collect())
}

/// `text` cut to at most `limit` bytes on a character boundary.
pub(super) fn bounded(text: &str, limit: usize) -> String {
    let mut end = text.len().min(limit);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

/// One provider tool call and its result, bounded for history.
pub(super) fn activity(
    tool: &str,
    callId: &str,
    input: &str,
    failed: bool,
    sources: impl IntoIterator<Item = (String, String)>,
    output: &str,
) -> ContentBlock {
    let sources: Vec<_> = sources
        .into_iter()
        .filter(|(url, _)| !url.is_empty() && url.len() <= URL)
        .take(SOURCES)
        .map(|(url, title)| NativeToolSource {
            url,
            title: Some(bounded(&title, TITLE)).filter(|title| !title.is_empty()),
        })
        .collect();
    ContentBlock {
        kind: "nativeTool".into(),
        text: None,
        toolCall: None,
        toolResult: None,
        artifact: None,
        nativeTool: Some(NativeToolActivity {
            tool: bounded(tool, 128),
            callId: bounded(callId, 256),
            input: Some(bounded(input, INPUT)).filter(|input| !input.is_empty()),
            status: if failed { "failed" } else { "completed" }.into(),
            sources: Some(sources).filter(|sources| !sources.is_empty()),
            output: Some(bounded(output, OUTPUT)).filter(|output| !output.is_empty()),
            suggestions: None,
        }),
    }
}

/// Adds a count of provider tool use to `usage`.
pub(super) fn meter(usage: &mut GatewayUsage, metric: &str, unit: &str, amount: u64) {
    usage.quantities.push(GatewayUsageQuantity {
        metric: metric.into(),
        unit: unit.into(),
        quantity: Some(amount.to_string()),
        provenance: GatewayUsageProvenance::Reported,
        includedIn: None,
    });
}

/// The sum of two usages by metric and unit; `raw` is the later one's.
pub(super) fn sum(earlier: &GatewayUsage, later: &GatewayUsage) -> GatewayUsage {
    let mut total = later.clone();
    for quantity in &earlier.quantities {
        let Some(amount) = quantity
            .quantity
            .as_ref()
            .and_then(|value| value.parse::<u64>().ok())
        else {
            continue;
        };
        match total
            .quantities
            .iter_mut()
            .find(|own| own.metric == quantity.metric && own.unit == quantity.unit)
        {
            Some(own) => {
                let current = own
                    .quantity
                    .as_ref()
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(0);
                own.quantity = Some((current + amount).to_string());
                own.provenance = GatewayUsageProvenance::Reported;
            }
            None => total.quantities.push(quantity.clone()),
        }
    }
    total
}

/// Reports usage as the sum of earlier responses of one inference and the current one.
pub(super) struct Continued<'a> {
    pub inner: &'a dyn EventSink,
    pub earlier: GatewayUsage,
    pub latest: std::sync::Mutex<Option<GatewayUsage>>,
}

#[async_trait::async_trait]
impl EventSink for Continued<'_> {
    async fn emit(&self, kind: &str, payload: Value) -> Result<()> {
        self.inner.emit(kind, payload).await
    }
    async fn usage(&self, usage: &GatewayUsage) -> Result<()> {
        *self
            .latest
            .lock()
            .map_err(|_| Fault::new("model.usage", "Usage state is unavailable"))? =
            Some(usage.clone());
        self.inner.usage(&sum(&self.earlier, usage)).await
    }
    async fn remoteOperation(
        &self,
        operation: &ArmillaryProtocol::ModelOperationResult,
    ) -> Result<()> {
        self.inner.remoteOperation(operation).await
    }
    fn executionAuthority(&self) -> Option<ArmillaryCore::Gateway::Ledger::DispatchAuthority> {
        self.inner.executionAuthority()
    }
}
