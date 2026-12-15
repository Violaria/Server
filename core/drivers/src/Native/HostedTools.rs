//! Provider tools shared by every driver: declarations a binding makes under
//! the `nativeTools` profile, their grants, and the `nativeTool` block that
//! records one call and its result.
use super::*;
use ArmillaryProtocol::{
    ContentBlock, GatewayUsage, GatewayUsageProvenance, GatewayUsageQuantity, ModelBinding,
    NativeToolActivity, NativeToolSource,
};
use ArmillaryServerPorts::ModelControls::ControlValues;
use std::collections::BTreeSet;

/// The profile under which a binding may declare provider tools.
pub(super) const Profile: &str = "NativeTools";
const DeclarationCount: usize = 16;
const InputBytes: usize = 4096;
const OutputBytes: usize = 8192;
const SourceCount: usize = 32;
const TitleBytes: usize = 512;
const UrlBytes: usize = 2048;

/// Removes the binding's `tools` from the resolved parameters and returns the
/// declarations this inference sends. `name` gives the stable name a
/// declaration is granted under, or nothing when the driver has no such tool.
/// Without a context (binding validation) every declaration is returned.
pub(super) fn Declarations(
    Parameters: &mut Value,
    Binding: &ModelBinding,
    Controls: Option<&ControlValues>,
    Context: Option<&InferenceContext<'_>>,
    Driver: &str,
    Name: fn(&Value) -> Option<String>,
) -> Result<Vec<Value>> {
    let Recipe = Binding
        .Recipe
        .as_ref()
        .ok_or_else(|| Fault::New("Model.Recipe", "Native models require a Recipe"))?;
    let Compiled =
        ArmillaryServerPorts::ModelControls::Compile(Recipe.Controls.as_ref(), Controls)?;
    if Compiled.contains_key("tools") {
        return Err(Fault::New(
            "Model.ToolAuthority",
            "Native tool declarations cannot be changed by a control",
        ));
    }
    let Some(Declared) = Parameters
        .as_object_mut()
        .ok_or_else(|| Fault::New("Model.Parameter", "Native parameters must be an object"))?
        .remove("tools")
    else {
        return Ok(vec![]);
    };
    if Recipe.Profile != Profile {
        return Err(Fault::New(
            "Model.ParameterOwned",
            "Provider tools require the nativeTools profile",
        ));
    }
    let Declared = Declared
        .as_array()
        .filter(|Items| Items.len() <= DeclarationCount)
        .ok_or_else(|| Fault::New("Model.Parameter", "Native tools must be a bounded array"))?;
    let mut Names = BTreeSet::new();
    let mut Tools = Vec::new();
    for Tool in Declared {
        let Granted = Name(Tool).ok_or_else(|| {
            Fault::New(
                "Model.ProfileUnsupported",
                "The driver has no such provider tool",
            )
        })?;
        if !Names.insert(Granted.clone()) {
            return Err(Fault::New(
                "Model.Parameter",
                "Duplicate native tool declaration",
            ));
        }
        Tools.push((Granted, Tool.clone()));
    }
    let Some(Context) = Context else {
        return Ok(Tools.into_iter().map(|(_, Tool)| Tool).collect());
    };
    // Summaries and selectors run without provider tools.
    if Context.ModelTools == ArmillaryServerPorts::NativeTools::ModelToolMode::Disabled {
        return Ok(vec![]);
    }
    for (Granted, _) in &Tools {
        if !Context.AuthorizesNativeTool(Driver, &json!(Granted)) {
            return Err(Fault::New(
                "Model.ToolAuthority",
                "Native tool is not authorized in this inference scope",
            )
            .Param("Tool", Granted.as_str()));
        }
    }
    Ok(Tools.into_iter().map(|(_, Tool)| Tool).collect())
}

/// `text` cut to at most `limit` bytes on a character boundary.
pub(super) fn Bounded(Text: &str, Limit: usize) -> String {
    let mut End = Text.len().min(Limit);
    while !Text.is_char_boundary(End) {
        End -= 1;
    }
    Text[..End].to_owned()
}

/// One provider tool call and its result, bounded for history.
pub(super) fn Activity(
    Tool: &str,
    CallId: &str,
    Input: &str,
    Failed: bool,
    Sources: impl IntoIterator<Item = (String, String)>,
    Output: &str,
) -> ContentBlock {
    let Sources: Vec<_> = Sources
        .into_iter()
        .filter(|(Url, _)| !Url.is_empty() && Url.len() <= UrlBytes)
        .take(SourceCount)
        .map(|(Url, Title)| NativeToolSource {
            Url,
            Title: Some(Bounded(&Title, TitleBytes)).filter(|Title| !Title.is_empty()),
        })
        .collect();
    ContentBlock {
        Kind: "NativeTool".into(),
        Text: None,
        ToolCall: None,
        ToolResult: None,
        Artifact: None,
        NativeTool: Some(NativeToolActivity {
            Tool: Bounded(Tool, 128),
            CallId: Bounded(CallId, 256),
            Input: Some(Bounded(Input, InputBytes)).filter(|Input| !Input.is_empty()),
            Status: if Failed { "Failed" } else { "Completed" }.into(),
            Sources: Some(Sources).filter(|Sources| !Sources.is_empty()),
            Output: Some(Bounded(Output, OutputBytes)).filter(|Output| !Output.is_empty()),
            Suggestions: None,
        }),
    }
}

/// Adds a count of provider tool use to `usage`.
pub(super) fn Meter(Usage: &mut GatewayUsage, Metric: &str, Unit: &str, Amount: u64) {
    Usage.Quantities.push(GatewayUsageQuantity {
        Metric: Metric.into(),
        Unit: Unit.into(),
        Quantity: Some(Amount.to_string()),
        Provenance: GatewayUsageProvenance::Reported,
        IncludedIn: None,
    });
}

/// The sum of two usages by metric and unit; `raw` is the later one's.
pub(super) fn Sum(Earlier: &GatewayUsage, Later: &GatewayUsage) -> GatewayUsage {
    let mut Total = Later.clone();
    if Total.ReportedTier.is_none() {
        Total.ReportedTier.clone_from(&Earlier.ReportedTier);
    }
    for Quantity in &Earlier.Quantities {
        let Some(Amount) = Quantity
            .Quantity
            .as_ref()
            .and_then(|Value| Value.parse::<u64>().ok())
        else {
            continue;
        };
        match Total
            .Quantities
            .iter_mut()
            .find(|Own| Own.Metric == Quantity.Metric && Own.Unit == Quantity.Unit)
        {
            Some(Own) => {
                let Current = Own
                    .Quantity
                    .as_ref()
                    .and_then(|Value| Value.parse::<u64>().ok())
                    .unwrap_or(0);
                Own.Quantity = Some((Current + Amount).to_string());
                Own.Provenance = GatewayUsageProvenance::Reported;
            }
            None => Total.Quantities.push(Quantity.clone()),
        }
    }
    Total
}

/// Reports usage as the sum of earlier responses of one inference and the current one.
pub(super) struct Continued<'a> {
    pub Inner: &'a dyn EventSink,
    pub Earlier: GatewayUsage,
    pub Latest: std::sync::Mutex<Option<GatewayUsage>>,
}

#[async_trait::async_trait]
impl EventSink for Continued<'_> {
    async fn Emit(&self, Kind: &str, Payload: Value) -> Result<()> {
        self.Inner.Emit(Kind, Payload).await
    }
    async fn Usage(&self, Usage: &GatewayUsage) -> Result<()> {
        *self
            .Latest
            .lock()
            .map_err(|_| Fault::New("Model.Usage", "Usage state is unavailable"))? =
            Some(Usage.clone());
        self.Inner.Usage(&Sum(&self.Earlier, Usage)).await
    }
    async fn RemoteOperation(
        &self,
        Operation: &ArmillaryProtocol::ModelOperationResult,
    ) -> Result<()> {
        self.Inner.RemoteOperation(Operation).await
    }
    fn ExecutionAuthority(
        &self,
    ) -> Option<ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority> {
        self.Inner.ExecutionAuthority()
    }
}
