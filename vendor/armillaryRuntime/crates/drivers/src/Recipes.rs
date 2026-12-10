//! Native request composition. Raw values stay private; evidence contains names only.
use crate::Parameters::{self, ParameterLayer, ParameterPlan};
use ArmillaryCore::ModelControls::{self, ControlValues};
use ArmillaryCore::{Fault, Result};
use ArmillaryProtocol::{
    BackendInstance, DriverManifest, ModelBinding, ModelRecipeOptions, ModelRequestLayer,
    ModelRequestOptions, ModelRequestValue,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const MAX_RECIPE_BYTES: usize = 1_048_576;

fn fault(code: &str, message: &str) -> Fault {
    Fault::new(&format!("model.{code}"), message)
}
fn bounded(value: &impl serde::Serialize) -> Result<()> {
    if ArmillaryCore::StableJson::toVec(value).expect("JSON").len() > MAX_RECIPE_BYTES {
        return Err(fault(
            "recipeLimit",
            "Model request configuration exceeds its size limit",
        ));
    }
    // A small body can repeat a very long ancestor key across many leaf paths.
    // Bound traversal/evidence amplification before planning allocates those paths.
    fn walk(value: &Value, prefix: usize, total: &mut usize) -> Result<()> {
        if *total > 8 * MAX_RECIPE_BYTES {
            return Err(fault(
                "recipeLimit",
                "Model request structure exceeds its path budget",
            ));
        }
        match value {
            Value::Object(fields) => {
                for (key, item) in fields {
                    let length = prefix
                        + 1
                        + key.len()
                        + key
                            .bytes()
                            .filter(|byte| matches!(byte, b'~' | b'/'))
                            .count();
                    *total = total.saturating_add(length);
                    walk(item, length, total)?;
                }
            }
            Value::Array(items) => {
                for item in items {
                    // Conservative index length, without allocating a path string.
                    let length = prefix + 21;
                    *total = total.saturating_add(length);
                    walk(item, length, total)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    walk(&json!(value), 0, &mut 0)?;
    Ok(())
}
fn wire(name: &str, value: &impl serde::Serialize) -> Result<()> {
    bounded(value)?;
    // Schema errors may contain raw parameter/header values. Do not propagate them.
    ArmillaryProtocol::ValidateDocument(name, &json!(value))
        .map_err(|_| fault("recipeInvalid", "Invalid native model Recipe contract"))
}
pub fn validateInstance(manifest: &DriverManifest, instance: &BackendInstance) -> Result<()> {
    if manifest.id != instance.driver.as_str() {
        return Err(fault(
            "recipeIdentity",
            "Recipe driver differs from its resolved instance",
        ));
    }
    if let Some(defaults) = &instance.modelDefaults {
        if manifest.modelRecipes.is_none() {
            return Err(fault(
                "recipeUnsupported",
                "Driver does not support native model defaults",
            ));
        }
        wire("ModelRequestLayer", defaults)?;
        validateOptions(defaults.requestOptions.as_ref())?;
    }
    Ok(())
}
pub fn validateBinding(
    manifest: &DriverManifest,
    instance: &BackendInstance,
    binding: &ModelBinding,
) -> Result<()> {
    validateInstance(manifest, instance)?;
    if binding.instance.id != instance.id || binding.instance.revision != instance.revision {
        return Err(fault(
            "recipeIdentity",
            "Recipe instance differs from its resolved revision",
        ));
    }
    let Some(recipe) = &binding.recipe else {
        if instance.modelDefaults.is_some() || manifest.modelRecipes.is_some() {
            return Err(fault(
                "recipeRequired",
                "Native model driver requires an explicit Recipe",
            ));
        }
        return Ok(());
    };
    wire("ModelRecipeOptions", recipe)?;
    if recipe.candidateSelection.is_some() && ArmillaryCore::singleMessageProfile(&recipe.profile) {
        return Err(fault(
            "profileUnsupported",
            "Candidate selection requires an implemented multi-candidate profile",
        ));
    }
    bounded(&binding.parameters)?;
    if !binding.parameters.is_object() {
        return Err(fault(
            "parameterObject",
            "Native parameters must be a JSON object",
        ));
    }
    let support = manifest.modelRecipes.as_ref().ok_or_else(|| {
        fault(
            "recipeUnsupported",
            "Driver does not support native model Recipes",
        )
    })?;
    if support.version != recipe.version || !support.profiles.contains(&recipe.profile) {
        return Err(fault(
            "profileUnsupported",
            "Driver does not implement the requested execution profile",
        ));
    }
    if let Some(controls) = &recipe.controls {
        ModelControls::validateDeclarations(controls)?;
    }
    validateOptions(recipe.requestOptions.as_ref())?;
    Ok(())
}

fn pointer(path: &str) -> Result<Vec<String>> {
    let error = || fault("parameterPointer", "Expected a non-root JSON Pointer");
    if !path.starts_with('/') {
        return Err(error());
    }
    let mut chars = path.chars();
    while let Some(character) = chars.next() {
        if character == '~' && !matches!(chars.next(), Some('0' | '1')) {
            return Err(error());
        }
    }
    Ok(path[1..]
        .split('/')
        .map(|path| path.replace("~1", "/").replace("~0", "~"))
        .collect())
}
fn escape(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}
fn leaves(value: &Value, path: &str, paths: &mut BTreeSet<String>) {
    if let Some(fields) = value.as_object().filter(|object| !object.is_empty()) {
        for (key, item) in fields {
            leaves(item, &format!("{path}/{}", escape(key)), paths);
        }
    } else {
        paths.insert(path.into());
    }
}
/// Admits control values against the frozen Recipe's declarations.
pub fn validateControls(binding: &ModelBinding, controls: Option<&ControlValues>) -> Result<()> {
    let Some(values) = controls else {
        return Ok(());
    };
    let declarations = binding
        .recipe
        .as_ref()
        .and_then(|recipe| recipe.controls.as_ref());
    // Standard controls and controls of other Route candidates are applied
    // or recorded as unapplied when the request is resolved.
    ModelControls::validateValues(
        declarations,
        &ModelControls::declaredOnly(declarations, values),
    )
}

fn header(name: &str) -> Result<String> {
    let key = reqwest::header::HeaderName::from_bytes(name.as_bytes())
        .map_err(|_| fault("requestHeader", "Invalid request header name"))?;
    let key = key.as_str();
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
    .contains(&key)
    {
        return Err(fault(
            "requestHeader",
            "Request header belongs to the HTTP transport",
        )
        .param("header", key));
    }
    Ok(key.into())
}
pub(crate) fn validateOptions(options: Option<&ModelRequestOptions>) -> Result<()> {
    let Some(options) = options else {
        return Ok(());
    };
    wire("ModelRequestOptions", options)?;
    let mut names = BTreeSet::new();
    for (name, value) in options.headers.iter().flatten() {
        let key = header(name)?;
        if !names.insert(key.clone()) {
            return Err(fault(
                "requestHeader",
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
        .contains(&key.as_str())
            && value.secretRef.is_none()
        {
            return Err(fault(
                "requestSecret",
                "Credential headers require Host secret references",
            ));
        }
        for text in [&value.value, &value.prefix].into_iter().flatten() {
            reqwest::header::HeaderValue::from_str(text)
                .map_err(|_| fault("requestHeader", "Invalid request header value"))?;
        }
    }
    for name in options.removeHeaders.iter().flatten() {
        header(name)?;
    }
    for parameter in options.query.iter().flatten() {
        if ["key", "api_key", "api-key", "token", "access_token"]
            .contains(&parameter.name.to_ascii_lowercase().as_str())
            && parameter.value.secretRef.is_none()
        {
            return Err(fault(
                "requestSecret",
                "Credential query parameters require Host secret references",
            ));
        }
    }
    Ok(())
}

fn layer(binding: &ModelBinding, recipe: &ModelRecipeOptions) -> ModelRequestLayer {
    ModelRequestLayer {
        parameters: binding
            .parameters
            .as_object()
            .expect("Validated object")
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        aliases: recipe.aliases.clone(),
        remove: recipe.remove.clone(),
        requestOptions: recipe.requestOptions.clone(),
        catalogRevision: recipe.catalogRevision.clone(),
    }
}

// Deliberately no Debug/Serialize: neither the body nor request values belong in logs.
pub struct ResolvedRecipe {
    pub parameters: Value,
    pub headers: BTreeMap<String, ModelRequestValue>,
    pub query: Vec<ArmillaryProtocol::ModelQueryParameter>,
    pub betas: BTreeSet<String>,
    evidence: Value,
    sources: BTreeMap<String, &'static str>,
    /// The output limit a standard control states, within the output budget.
    outputLimit: Option<u64>,
}
pub struct EffectiveRequest {
    pub body: Value,
    pub headers: BTreeMap<String, ModelRequestValue>,
    pub query: Vec<ArmillaryProtocol::ModelQueryParameter>,
    pub betas: BTreeSet<String>,
    pub evidence: Value,
    /// The layer each native field came from: `instanceDefaults`, `recipe`,
    /// `control` or `runtime`.
    pub sources: BTreeMap<String, &'static str>,
}

/// Adapters consume their own structured aliases. Raw JSON never requires catalog coverage.
pub fn resolve(
    manifest: &DriverManifest,
    instance: &BackendInstance,
    binding: &ModelBinding,
    controls: Option<&ControlValues>,
    mut assemble: impl FnMut(ParameterPlan) -> Result<ParameterLayer>,
) -> Result<ResolvedRecipe> {
    validateBinding(manifest, instance, binding)?;
    validateControls(binding, controls)?;
    let recipe = binding
        .recipe
        .as_ref()
        .ok_or_else(|| fault("recipeRequired", "Native Recipe is required"))?;
    let catalog = manifest
        .modelRecipes
        .as_ref()
        .and_then(|support| support.catalog.as_ref());
    let mut inputs: Vec<(&'static str, ModelRequestLayer)> = instance
        .modelDefaults
        .iter()
        .cloned()
        .map(|layer| ("instanceDefaults", layer))
        .collect();
    inputs.push(("recipe", layer(binding, recipe)));
    if let Some(declarations) = &recipe.controls {
        inputs.push((
            "control",
            ModelRequestLayer {
                parameters: ModelControls::compile(Some(declarations), controls)?
                    .into_iter()
                    .collect(),
                remove: None,
                aliases: None,
                requestOptions: None,
                catalogRevision: None,
            },
        ));
    }
    // Standard controls the Recipe does not declare reach the request through
    // the driver's catalog; values this candidate cannot apply are recorded.
    let standard = ModelControls::standard(
        catalog.map(|catalog| json!(catalog)).as_ref(),
        &binding.providerModel,
        binding.maxOutputTokens,
    );
    let mut aliases = BTreeMap::new();
    let mut unapplied = Vec::new();
    let mut outputLimit = None;
    for (name, value) in controls.into_iter().flatten() {
        if recipe
            .controls
            .as_ref()
            .is_some_and(|declared| declared.contains_key(name))
        {
            continue;
        }
        match standard.get(name) {
            Some(control) if ModelControls::admits(control, value) => {
                if name == ModelControls::OUTPUT_LIMIT {
                    outputLimit = value.as_u64();
                } else if let Some(native) = &control.native {
                    aliases.insert(native.clone(), value.clone());
                }
            }
            _ => unapplied.push(name.clone()),
        }
    }
    if !aliases.is_empty() {
        inputs.push((
            "control",
            ModelRequestLayer {
                parameters: Default::default(),
                remove: None,
                aliases: Some(aliases),
                requestOptions: None,
                catalogRevision: catalog.map(|catalog| catalog.revision.clone()),
            },
        ));
    }
    let mut layers = Vec::new();
    let mut sources = BTreeMap::new();
    let mut headers = BTreeMap::new();
    let mut query = vec![];
    let mut advisory = BTreeSet::new();
    for (source, input) in inputs {
        wire("ModelRequestLayer", &input)?;
        let aliases = input
            .aliases
            .as_ref()
            .map(|value| json!(value))
            // A layer that uses no aliases contributes the empty alias set.
            .unwrap_or_else(|| json!({}));
        if aliases != json!({})
            && (catalog.is_none()
                || input.catalogRevision.as_deref()
                    != catalog.map(|catalog| catalog.revision.as_str()))
        {
            return Err(fault(
                "catalogRevision",
                "Alias interpretation requires the exact driver catalog revision",
            ));
        }
        let rules = catalog
            .map(|catalog| json!(catalog))
            // A driver without a catalog interprets no aliases: its rule set is empty.
            .unwrap_or_else(|| json!({"parameters":{}}));
        let plan = Parameters::plan(&rules, &aliases, &json!(input.parameters))?;
        advisory.extend(plan.advisoryParameters.iter().cloned());
        let mut compiled = assemble(plan)?;
        // A layer that removes nothing lists no removals.
        compiled.remove = input.remove.unwrap_or_default();
        for removed in &compiled.remove {
            sources.retain(|path: &String, _| {
                path != removed && !path.starts_with(&format!("{removed}/"))
            });
        }
        let mut written = BTreeSet::new();
        leaves(&compiled.body, "", &mut written);
        sources.extend(
            written
                .into_iter()
                .filter(|path| !path.is_empty())
                .map(|path| (path, source)),
        );
        layers.push(compiled);
        if let Some(options) = input.requestOptions {
            validateOptions(Some(&options))?;
            for name in options.removeHeaders.into_iter().flatten() {
                if headers.remove(&header(&name)?).is_none() {
                    return Err(fault(
                        "requestHeaderRemove",
                        "Header removal requires an inherited header",
                    ));
                }
            }
            for (name, value) in options.headers.into_iter().flatten() {
                headers.insert(header(&name)?, value);
            }
            if let Some(next) = options.query {
                query = next;
            }
        }
    }
    let parameters = Parameters::compose(&layers)?;
    bounded(&parameters.body)?;
    let evidence = json!({"version":"1","driver":instance.driver,
        "instance":{"id":instance.id,"revision":instance.revision},
        "binding":{"id":binding.id,"revision":binding.revision},"profile":recipe.profile,
        "catalogRevision":catalog.map(|catalog| &catalog.revision),"controls":recipe.controls.as_ref().map(|controls| controls.keys().collect::<Vec<_>>()),
        "overwrittenPathCount":parameters.overwrittenPaths.len(),
        "overwrittenPathsTruncated":parameters.overwrittenPaths.len()>256 || parameters.overwrittenPaths.iter().any(|path|path.len()>512),
        "overwrittenPaths":parameters.overwrittenPaths.iter().filter(|path|path.len()<=512).take(256).collect::<Vec<_>>(),
        "advisoryParameterCount":advisory.len(),"advisoryParametersTruncated":advisory.len()>256 || advisory.iter().any(|path|path.len()>512),
        "advisoryParameters":advisory.iter().filter(|path|path.len()<=512).take(256).collect::<Vec<_>>(),
        "headerNames":headers.keys().collect::<Vec<_>>(),"queryNames":query.iter().map(|query| &query.name).collect::<Vec<_>>(),
        "unappliedControls":unapplied,"outputLimitControl":outputLimit});
    Ok(ResolvedRecipe {
        parameters: parameters.body,
        headers,
        query,
        betas: parameters.betas,
        evidence,
        sources,
        outputLimit,
    })
}

pub struct FieldConstraint<'a> {
    pub pointer: &'a str,
    pub value: Value,
}
pub struct OutputBudget<'a> {
    pub pointer: &'a str,
    pub maximum: u64,
    pub remaining: u64,
}

fn insert(target: &mut Value, path: &str, value: Value) -> Result<()> {
    let keys = pointer(path)?;
    let mut node = target;
    for key in &keys[..keys.len() - 1] {
        let object = node.as_object_mut().ok_or_else(|| {
            fault(
                "parameterConflict",
                "Runtime parameter crosses a non-object",
            )
        })?;
        node = object.entry(key.clone()).or_insert_with(|| json!({}));
    }
    node.as_object_mut()
        .ok_or_else(|| {
            fault(
                "parameterConflict",
                "Runtime parameter crosses a non-object",
            )
        })?
        .insert(keys.last().expect("Non-root pointer").clone(), value);
    Ok(())
}
impl ResolvedRecipe {
    /// Identity/history/tools come from the adapter's typed, authorized sections.
    /// Constraints are profile-dependent; an explicit conflicting value is never rewritten.
    pub fn finish(
        mut self,
        owned: Value,
        constraints: &[FieldConstraint<'_>],
        budget: OutputBudget<'_>,
    ) -> Result<EffectiveRequest> {
        let fields = owned
            .as_object()
            .ok_or_else(|| fault("requestOwned", "Runtime request fields must be an object"))?;
        for (key, value) in fields {
            if self.parameters.get(key).is_some() {
                return Err(fault(
                    "parameterOwned",
                    "Native parameter conflicts with a runtime-owned field",
                )
                .param("path", format!("/{}", escape(key))));
            }
            self.parameters[key] = value.clone();
        }
        for constraint in constraints {
            if let Some(value) = self.parameters.pointer(constraint.pointer) {
                if value != &constraint.value {
                    return Err(fault(
                        "profileConflict",
                        "Parameter requires a different execution profile",
                    )
                    .param("path", constraint.pointer));
                }
            } else {
                insert(
                    &mut self.parameters,
                    constraint.pointer,
                    constraint.value.clone(),
                )?;
            }
        }
        let capacity = budget
            .maximum
            .min(budget.remaining)
            .min(self.outputLimit.unwrap_or(u64::MAX));
        if capacity == 0 {
            return Err(fault("budgetConflict", "No output token budget remains"));
        }
        let explicit = self.parameters.pointer(budget.pointer).is_some();
        let output = if let Some(value) = self.parameters.pointer(budget.pointer) {
            value
                .as_u64()
                .filter(|number| *number > 0 && *number <= capacity)
                .ok_or_else(|| {
                    fault(
                        "budgetConflict",
                        "Explicit output limit exceeds available capacity or is invalid",
                    )
                })?
        } else {
            insert(&mut self.parameters, budget.pointer, json!(capacity))?;
            capacity
        };
        let mut paths = BTreeSet::new();
        // Only configuration paths, never transcript contents or model tool arguments.
        for key in fields.keys() {
            self.evidence["runtimeFields"][key] = json!(true);
        }
        for key in self
            .parameters
            .as_object()
            .expect("Object")
            .keys()
            .filter(|key| !fields.contains_key(*key))
        {
            leaves(
                &self.parameters[key],
                &format!("/{}", escape(key)),
                &mut paths,
            );
        }
        self.evidence["parameterPathCount"] = json!(paths.len());
        self.evidence["parameterPathsTruncated"] =
            json!(paths.len() > 256 || paths.iter().any(|path| path.len() > 512));
        self.evidence["parameterPaths"] = json!(
            paths
                .iter()
                .filter(|path| path.len() <= 512)
                .take(256)
                .collect::<Vec<_>>()
        );
        self.evidence["outputBudget"] = json!({"path":budget.pointer,"maximum":budget.maximum,"remaining":budget.remaining,"effective":output,"explicit":explicit});
        // Fields the Runtime writes: its own sections, profile constraints it
        // inserted and the output limit.
        let mut sources = self.sources;
        for key in fields.keys() {
            sources.insert(format!("/{}", escape(key)), "runtime");
        }
        for constraint in constraints {
            sources
                .entry(constraint.pointer.into())
                .or_insert("runtime");
        }
        if !explicit {
            sources.insert(budget.pointer.into(), "runtime");
        }
        sources.retain(|path, _| self.parameters.pointer(path).is_some());
        Ok(EffectiveRequest {
            body: self.parameters,
            headers: self.headers,
            query: self.query,
            betas: self.betas,
            evidence: self.evidence,
            sources,
        })
    }
}
