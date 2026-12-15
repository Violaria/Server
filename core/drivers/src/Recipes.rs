//! Native request composition. Raw values stay private; evidence contains names only.
use crate::Parameters::{self, ParameterLayer, ParameterPlan};
use ArmillaryProtocol::{
    BackendInstance, DriverManifest, ModelBinding, ModelRecipeOptions, ModelRequestLayer,
    ModelRequestOptions, ModelRequestValue,
};
use ArmillaryServerPorts::ModelControls::{self, ControlValues};
use ArmillaryServerPorts::{Fault, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const MaxRecipeBytes: usize = 1_048_576;

fn Fault(Code: &str, Message: &str) -> Fault {
    Fault::New(&format!("Model.{Code}"), Message)
}
fn Bounded(Value: &impl serde::Serialize) -> Result<()> {
    if ArmillaryServerPorts::StableJson::ToVec(Value)
        .expect("JSON")
        .len()
        > MaxRecipeBytes
    {
        return Err(Fault(
            "RecipeLimit",
            "Model request configuration exceeds its size limit",
        ));
    }
    // A small body can repeat a very long ancestor key across many leaf paths.
    // Bound traversal/evidence amplification before planning allocates those paths.
    fn Walk(Value: &Value, Prefix: usize, Total: &mut usize) -> Result<()> {
        if *Total > 8 * MaxRecipeBytes {
            return Err(Fault(
                "RecipeLimit",
                "Model request structure exceeds its path budget",
            ));
        }
        match Value {
            Value::Object(Fields) => {
                for (Key, Item) in Fields {
                    let Length = Prefix
                        + 1
                        + Key.len()
                        + Key
                            .bytes()
                            .filter(|Byte| matches!(Byte, b'~' | b'/'))
                            .count();
                    *Total = Total.saturating_add(Length);
                    Walk(Item, Length, Total)?;
                }
            }
            Value::Array(Items) => {
                for Item in Items {
                    // Conservative index length, without allocating a path string.
                    let Length = Prefix + 21;
                    *Total = Total.saturating_add(Length);
                    Walk(Item, Length, Total)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    Walk(&json!(Value), 0, &mut 0)?;
    Ok(())
}
fn Wire(Name: &str, Value: &impl serde::Serialize) -> Result<()> {
    Bounded(Value)?;
    // Schema errors may contain raw parameter/header values. Do not propagate them.
    ArmillaryProtocol::ValidateDocument(Name, &json!(Value))
        .map_err(|_| Fault("RecipeInvalid", "Invalid native model Recipe contract"))
}
pub fn ValidateInstance(Manifest: &DriverManifest, Instance: &BackendInstance) -> Result<()> {
    if Manifest.Id != Instance.Driver.as_str() {
        return Err(Fault(
            "RecipeIdentity",
            "Recipe driver differs from its resolved instance",
        ));
    }
    if let Some(Defaults) = &Instance.ModelDefaults {
        if Manifest.ModelRecipes.is_none() {
            return Err(Fault(
                "RecipeUnsupported",
                "Driver does not support native model defaults",
            ));
        }
        Wire("ModelRequestLayer", Defaults)?;
        ValidateOptions(Defaults.RequestOptions.as_ref())?;
    }
    Ok(())
}
pub fn ValidateBinding(
    Manifest: &DriverManifest,
    Instance: &BackendInstance,
    Binding: &ModelBinding,
) -> Result<()> {
    ValidateInstance(Manifest, Instance)?;
    if Binding.Instance.Id != Instance.Id {
        return Err(Fault(
            "RecipeIdentity",
            "Recipe instance differs from the resolved instance",
        ));
    }
    let Some(Recipe) = &Binding.Recipe else {
        if Instance.ModelDefaults.is_some() || Manifest.ModelRecipes.is_some() {
            return Err(Fault(
                "RecipeRequired",
                "Native model driver requires an explicit Recipe",
            ));
        }
        return Ok(());
    };
    Wire("ModelRecipeOptions", Recipe)?;
    if Recipe.CandidateSelection.is_some()
        && ArmillaryServerPorts::SingleMessageProfile(&Recipe.Profile)
    {
        return Err(Fault(
            "ProfileUnsupported",
            "Candidate selection requires an implemented multi-candidate profile",
        ));
    }
    Bounded(&Binding.Parameters)?;
    if !Binding.Parameters.is_object() {
        return Err(Fault(
            "ParameterObject",
            "Native parameters must be a JSON object",
        ));
    }
    let Support = Manifest.ModelRecipes.as_ref().ok_or_else(|| {
        Fault(
            "RecipeUnsupported",
            "Driver does not support native model Recipes",
        )
    })?;
    if Support.Version != Recipe.Version || !Support.Profiles.contains(&Recipe.Profile) {
        return Err(Fault(
            "ProfileUnsupported",
            "Driver does not implement the requested execution profile",
        ));
    }
    if let Some(Controls) = &Recipe.Controls {
        ModelControls::ValidateDeclarations(Controls)?;
    }
    ValidateOptions(Recipe.RequestOptions.as_ref())?;
    Ok(())
}

fn Pointer(Path: &str) -> Result<Vec<String>> {
    let Error = || Fault("ParameterPointer", "Expected a non-root JSON Pointer");
    if !Path.starts_with('/') {
        return Err(Error());
    }
    let mut Chars = Path.chars();
    while let Some(Character) = Chars.next() {
        if Character == '~' && !matches!(Chars.next(), Some('0' | '1')) {
            return Err(Error());
        }
    }
    Ok(Path[1..]
        .split('/')
        .map(|Path| Path.replace("~1", "/").replace("~0", "~"))
        .collect())
}
fn Escape(Key: &str) -> String {
    Key.replace('~', "~0").replace('/', "~1")
}
fn Leaves(Value: &Value, Path: &str, Paths: &mut BTreeSet<String>) {
    if let Some(Fields) = Value.as_object().filter(|Object| !Object.is_empty()) {
        for (Key, Item) in Fields {
            Leaves(Item, &format!("{Path}/{}", Escape(Key)), Paths);
        }
    } else {
        Paths.insert(Path.into());
    }
}
/// Admits control values against the frozen Recipe's declarations.
pub fn ValidateControls(Binding: &ModelBinding, Controls: Option<&ControlValues>) -> Result<()> {
    let Some(Values) = Controls else {
        return Ok(());
    };
    let Declarations = Binding
        .Recipe
        .as_ref()
        .and_then(|Recipe| Recipe.Controls.as_ref());
    // Standard controls and controls of other Route candidates are applied
    // or recorded as unapplied when the request is resolved.
    ModelControls::ValidateValues(
        Declarations,
        &ModelControls::DeclaredOnly(Declarations, Values),
    )
}

fn Header(Name: &str) -> Result<String> {
    let Key = reqwest::header::HeaderName::from_bytes(Name.as_bytes())
        .map_err(|_| Fault("RequestHeader", "Invalid request header name"))?;
    let Key = Key.as_str();
    if [
        "host",
        "content-length",
        "content-type",
        "connection",
        "transfer-encoding",
        "upgrade",
        "te",
        "trailer",
        "keep-alive",
        "proxy-authorization",
        "proxy-authenticate",
    ]
    .contains(&Key)
    {
        return Err(Fault(
            "RequestHeader",
            "Request header belongs to the HTTP transport",
        )
        .Param("Header", Key));
    }
    Ok(Key.into())
}
pub(crate) fn ValidateOptions(Options: Option<&ModelRequestOptions>) -> Result<()> {
    let Some(Options) = Options else {
        return Ok(());
    };
    Wire("ModelRequestOptions", Options)?;
    let mut Names = BTreeSet::new();
    for (Name, Value) in Options.Headers.iter().flatten() {
        let Key = Header(Name)?;
        if !Names.insert(Key.clone()) {
            return Err(Fault(
                "RequestHeader",
                "Duplicate case-insensitive request header",
            ));
        }
        if [
            "authorization",
            "cookie",
            "x-api-key",
            "api-key",
            "x-goog-api-key",
        ]
        .contains(&Key.as_str())
            && Value.SecretRef.is_none()
        {
            return Err(Fault(
                "RequestSecret",
                "Credential headers require Host secret references",
            ));
        }
        for Text in [&Value.Value, &Value.Prefix].into_iter().flatten() {
            reqwest::header::HeaderValue::from_str(Text)
                .map_err(|_| Fault("RequestHeader", "Invalid request header value"))?;
        }
    }
    for Name in Options.RemoveHeaders.iter().flatten() {
        Header(Name)?;
    }
    for Parameter in Options.Query.iter().flatten() {
        if ["key", "api_key", "api-key", "token", "access_token"]
            .contains(&Parameter.Name.to_ascii_lowercase().as_str())
            && Parameter.Value.SecretRef.is_none()
        {
            return Err(Fault(
                "RequestSecret",
                "Credential query parameters require Host secret references",
            ));
        }
    }
    Ok(())
}

fn Layer(Binding: &ModelBinding, Recipe: &ModelRecipeOptions) -> ModelRequestLayer {
    ModelRequestLayer {
        Parameters: Binding
            .Parameters
            .as_object()
            .expect("Validated object")
            .iter()
            .map(|(Key, Value)| (Key.clone(), Value.clone()))
            .collect(),
        Aliases: Recipe.Aliases.clone(),
        Remove: Recipe.Remove.clone(),
        RequestOptions: Recipe.RequestOptions.clone(),
        CatalogRevision: Recipe.CatalogRevision.clone(),
    }
}

// Deliberately no Debug/Serialize: neither the body nor request values belong in logs.
pub struct ResolvedRecipe {
    pub Parameters: Value,
    pub Headers: BTreeMap<String, ModelRequestValue>,
    pub Query: Vec<ArmillaryProtocol::ModelQueryParameter>,
    pub Betas: BTreeSet<String>,
    Evidence: Value,
    Sources: BTreeMap<String, &'static str>,
    /// The output limit a standard control states, within the output budget.
    OutputLimit: Option<u64>,
}
pub struct EffectiveRequest {
    pub Body: Value,
    pub Headers: BTreeMap<String, ModelRequestValue>,
    pub Query: Vec<ArmillaryProtocol::ModelQueryParameter>,
    pub Betas: BTreeSet<String>,
    pub Evidence: Value,
    /// The layer each native field came from: `instanceDefaults`, `recipe`,
    /// `control` or `runtime`.
    pub Sources: BTreeMap<String, &'static str>,
}

/// Adapters consume their own structured aliases. Raw JSON never requires catalog coverage.
pub fn Resolve(
    Manifest: &DriverManifest,
    Instance: &BackendInstance,
    Binding: &ModelBinding,
    Controls: Option<&ControlValues>,
    mut Assemble: impl FnMut(ParameterPlan) -> Result<ParameterLayer>,
) -> Result<ResolvedRecipe> {
    ValidateBinding(Manifest, Instance, Binding)?;
    ValidateControls(Binding, Controls)?;
    let Recipe = Binding
        .Recipe
        .as_ref()
        .ok_or_else(|| Fault("RecipeRequired", "Native Recipe is required"))?;
    let Catalog = Manifest
        .ModelRecipes
        .as_ref()
        .and_then(|Support| Support.Catalog.as_ref());
    let mut Inputs: Vec<(&'static str, ModelRequestLayer)> = Instance
        .ModelDefaults
        .iter()
        .cloned()
        .map(|Layer| ("InstanceDefaults", Layer))
        .collect();
    Inputs.push(("Recipe", Layer(Binding, Recipe)));
    if let Some(Declarations) = &Recipe.Controls {
        Inputs.push((
            "Control",
            ModelRequestLayer {
                Parameters: ModelControls::Compile(Some(Declarations), Controls)?
                    .into_iter()
                    .collect(),
                Remove: None,
                Aliases: None,
                RequestOptions: None,
                CatalogRevision: None,
            },
        ));
    }
    // Standard controls the Recipe does not declare reach the request through
    // the driver's catalog; values this candidate cannot apply are recorded.
    let Standard = ModelControls::Standard(
        Catalog.map(|Catalog| json!(Catalog)).as_ref(),
        &Binding.ProviderModel,
        Binding.MaxOutputTokens,
    );
    let mut Aliases = BTreeMap::new();
    let mut Unapplied = Vec::new();
    let mut OutputLimit = None;
    for (Name, Value) in Controls.into_iter().flatten() {
        if Recipe
            .Controls
            .as_ref()
            .is_some_and(|Declared| Declared.contains_key(Name))
        {
            continue;
        }
        match Standard.get(Name) {
            Some(Control) if ModelControls::Admits(Control, Value) => {
                if Name == ModelControls::OutputLimit {
                    OutputLimit = Value.as_u64();
                } else if let Some(Native) = &Control.Native {
                    Aliases.insert(Native.clone(), Value.clone());
                }
            }
            _ => Unapplied.push(Name.clone()),
        }
    }
    if !Aliases.is_empty() {
        Inputs.push((
            "Control",
            ModelRequestLayer {
                Parameters: Default::default(),
                Remove: None,
                Aliases: Some(Aliases),
                RequestOptions: None,
                CatalogRevision: Catalog.map(|Catalog| Catalog.Revision.clone()),
            },
        ));
    }
    let mut Layers = Vec::new();
    let mut Sources = BTreeMap::new();
    let mut Headers = BTreeMap::new();
    let mut Query = vec![];
    let mut Advisory = BTreeSet::new();
    for (Source, Input) in Inputs {
        Wire("ModelRequestLayer", &Input)?;
        let Aliases = // A layer that uses no aliases contributes the empty alias set.
Input
            .Aliases
            .as_ref().map_or_else(|| json!({}), |Value| json!(Value));
        if Aliases != json!({})
            && (Catalog.is_none()
                || Input.CatalogRevision.as_deref()
                    != Catalog.map(|Catalog| Catalog.Revision.as_str()))
        {
            return Err(Fault(
                "CatalogRevision",
                "Alias interpretation requires the exact driver catalog revision",
            ));
        }
        let Rules = // A driver without a catalog interprets no aliases: its rule set is empty.
Catalog.map_or_else(|| json!({"Parameters":{}}), |Catalog| json!(Catalog));
        let Plan = Parameters::Plan(&Rules, &Aliases, &json!(Input.Parameters))?;
        Advisory.extend(Plan.AdvisoryParameters.iter().cloned());
        let mut Compiled = Assemble(Plan)?;
        // A layer that removes nothing lists no removals.
        Compiled.Remove = match Input.Remove {
            Some(Explicit) => Explicit,
            // No removals were requested.
            None => Default::default(),
        };
        for Removed in &Compiled.Remove {
            Sources.retain(|Path: &String, _| {
                Path != Removed && !Path.starts_with(&format!("{Removed}/"))
            });
        }
        let mut Written = BTreeSet::new();
        Leaves(&Compiled.Body, "", &mut Written);
        Sources.extend(
            Written
                .into_iter()
                .filter(|Path| !Path.is_empty())
                .map(|Path| (Path, Source)),
        );
        Layers.push(Compiled);
        if let Some(Options) = Input.RequestOptions {
            ValidateOptions(Some(&Options))?;
            for Name in Options.RemoveHeaders.into_iter().flatten() {
                if Headers.remove(&Header(&Name)?).is_none() {
                    return Err(Fault(
                        "RequestHeaderRemove",
                        "Header removal requires an inherited header",
                    ));
                }
            }
            for (Name, Value) in Options.Headers.into_iter().flatten() {
                Headers.insert(Header(&Name)?, Value);
            }
            if let Some(Next) = Options.Query {
                Query = Next;
            }
        }
    }
    let Parameters = Parameters::Compose(&Layers)?;
    Bounded(&Parameters.Body)?;
    let Evidence = json!({"Version":"1","Driver":Instance.Driver,
        "Instance":{"Id":Instance.Id,"Revision":Instance.Revision},
        "Binding":{"Id":Binding.Id,"Revision":Binding.Revision},"Profile":Recipe.Profile,
        "CatalogRevision":Catalog.map(|Catalog| &Catalog.Revision),"Controls":Recipe.Controls.as_ref().map(|Controls| Controls.keys().collect::<Vec<_>>()),
        "OverwrittenPathCount":Parameters.OverwrittenPaths.len(),
        "OverwrittenPathsTruncated":Parameters.OverwrittenPaths.len()>256 || Parameters.OverwrittenPaths.iter().any(|Path|Path.len()>512),
        "OverwrittenPaths":Parameters.OverwrittenPaths.iter().filter(|Path|Path.len()<=512).take(256).collect::<Vec<_>>(),
        "AdvisoryParameterCount":Advisory.len(),"AdvisoryParametersTruncated":Advisory.len()>256 || Advisory.iter().any(|Path|Path.len()>512),
        "AdvisoryParameters":Advisory.iter().filter(|Path|Path.len()<=512).take(256).collect::<Vec<_>>(),
        "HeaderNames":Headers.keys().collect::<Vec<_>>(),"QueryNames":Query.iter().map(|Query| &Query.Name).collect::<Vec<_>>(),
        "UnappliedControls":Unapplied,"OutputLimitControl":OutputLimit});
    Ok(ResolvedRecipe {
        Parameters: Parameters.Body,
        Headers,
        Query,
        Betas: Parameters.Betas,
        Evidence,
        Sources,
        OutputLimit,
    })
}

pub struct FieldConstraint<'a> {
    pub Pointer: &'a str,
    pub Value: Value,
}
pub struct OutputBudget<'a> {
    pub Pointer: &'a str,
    pub Maximum: u64,
    pub Remaining: u64,
}

fn Insert(Target: &mut Value, Path: &str, Value: Value) -> Result<()> {
    let Keys = Pointer(Path)?;
    let mut Node = Target;
    for Key in &Keys[..Keys.len() - 1] {
        let Object = Node.as_object_mut().ok_or_else(|| {
            Fault(
                "ParameterConflict",
                "Runtime parameter crosses a non-object",
            )
        })?;
        Node = Object.entry(Key.clone()).or_insert_with(|| json!({}));
    }
    Node.as_object_mut()
        .ok_or_else(|| {
            Fault(
                "ParameterConflict",
                "Runtime parameter crosses a non-object",
            )
        })?
        .insert(Keys.last().expect("Non-root pointer").clone(), Value);
    Ok(())
}
impl ResolvedRecipe {
    /// Identity/history/tools come from the adapter's typed, authorized sections.
    /// Constraints are profile-dependent; an explicit conflicting value is never rewritten.
    pub fn Finish(
        mut self,
        Owned: Value,
        Constraints: &[FieldConstraint<'_>],
        Budget: OutputBudget<'_>,
    ) -> Result<EffectiveRequest> {
        let Fields = Owned
            .as_object()
            .ok_or_else(|| Fault("RequestOwned", "Runtime request fields must be an object"))?;
        for (Key, Value) in Fields {
            if self.Parameters.get(Key).is_some() {
                return Err(Fault(
                    "ParameterOwned",
                    "Native parameter conflicts with a runtime-owned field",
                )
                .Param("Path", format!("/{}", Escape(Key))));
            }
            self.Parameters[Key] = Value.clone();
        }
        for Constraint in Constraints {
            if let Some(Value) = self.Parameters.pointer(Constraint.Pointer) {
                if Value != &Constraint.Value {
                    return Err(Fault(
                        "ProfileConflict",
                        "Parameter requires a different execution profile",
                    )
                    .Param("Path", Constraint.Pointer));
                }
            } else {
                Insert(
                    &mut self.Parameters,
                    Constraint.Pointer,
                    Constraint.Value.clone(),
                )?;
            }
        }
        let Capacity = Budget
            .Maximum
            .min(Budget.Remaining)
            .min(match self.OutputLimit {
                Some(Explicit) => Explicit,
                // No upper bound was declared.
                None => u64::MAX,
            });
        if Capacity == 0 {
            return Err(Fault("BudgetConflict", "No output token budget remains"));
        }
        let Explicit = self.Parameters.pointer(Budget.Pointer).is_some();
        let Output = if let Some(Value) = self.Parameters.pointer(Budget.Pointer) {
            Value
                .as_u64()
                .filter(|Number| *Number > 0 && *Number <= Capacity)
                .ok_or_else(|| {
                    Fault(
                        "BudgetConflict",
                        "Explicit output limit exceeds available capacity or is invalid",
                    )
                })?
        } else {
            Insert(&mut self.Parameters, Budget.Pointer, json!(Capacity))?;
            Capacity
        };
        let mut Paths = BTreeSet::new();
        // Only configuration paths, never transcript contents or model tool arguments.
        for Key in Fields.keys() {
            self.Evidence["RuntimeFields"][Key] = json!(true);
        }
        for Key in self
            .Parameters
            .as_object()
            .expect("Object")
            .keys()
            .filter(|Key| !Fields.contains_key(*Key))
        {
            Leaves(
                &self.Parameters[Key],
                &format!("/{}", Escape(Key)),
                &mut Paths,
            );
        }
        self.Evidence["ParameterPathCount"] = json!(Paths.len());
        self.Evidence["ParameterPathsTruncated"] =
            json!(Paths.len() > 256 || Paths.iter().any(|Path| Path.len() > 512));
        self.Evidence["ParameterPaths"] = json!(
            Paths
                .iter()
                .filter(|Path| Path.len() <= 512)
                .take(256)
                .collect::<Vec<_>>()
        );
        self.Evidence["OutputBudget"] = json!({"Path":Budget.Pointer,"Maximum":Budget.Maximum,"Remaining":Budget.Remaining,"Effective":Output,"Explicit":Explicit});
        // Fields the Runtime writes: its own sections, profile constraints it
        // inserted and the output limit.
        let mut Sources = self.Sources;
        for Key in Fields.keys() {
            Sources.insert(format!("/{}", Escape(Key)), "Runtime");
        }
        for Constraint in Constraints {
            Sources
                .entry(Constraint.Pointer.into())
                .or_insert("Runtime");
        }
        if !Explicit {
            Sources.insert(Budget.Pointer.into(), "Runtime");
        }
        Sources.retain(|Path, _| self.Parameters.pointer(Path).is_some());
        Ok(EffectiveRequest {
            Body: self.Parameters,
            Headers: self.Headers,
            Query: self.Query,
            Betas: self.Betas,
            Evidence: self.Evidence,
            Sources,
        })
    }
}
