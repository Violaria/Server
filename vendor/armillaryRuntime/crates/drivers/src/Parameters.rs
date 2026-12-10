//! Native parameter planning, independent of transport or Agent execution mode.
//! Catalogs describe forms; native JSON is never restricted to catalog keys.
use ArmillaryCore::{Fault, Result};
use serde_json::{Map, Value, json};
use std::{collections::BTreeSet, sync::OnceLock};

pub fn catalog() -> &'static Value {
    static CATALOG: OnceLock<Value> = OnceLock::new();
    CATALOG.get_or_init(|| {
        serde_json::from_str(include_str!("../catalogs/tabularium.json"))
            .expect("bundled parameter catalog must be valid JSON")
    })
}

#[derive(Clone, Debug)]
pub struct BetaRequirement {
    pub name: String,
    pub pointer: String,
    pub value: Value,
}

/// Pending adapter fields must be explicitly consumed before this becomes a layer.
#[derive(Debug)]
pub struct ParameterPlan {
    pub fields: Value,
    pub native: Value,
    pub adapterParameters: Map<String, Value>,
    pub advisoryParameters: BTreeSet<String>,
    betas: Vec<BetaRequirement>,
}

#[derive(Debug)]
pub struct ParameterLayer {
    pub body: Value,
    pub remove: Vec<String>,
    pub betas: Vec<BetaRequirement>,
}
impl ParameterLayer {
    pub fn native(body: Value) -> Result<Self> {
        object(&body)?;
        Ok(Self {
            body,
            remove: vec![],
            betas: vec![],
        })
    }
}

#[derive(Debug)]
pub struct EffectiveParameters {
    pub body: Value,
    pub betas: BTreeSet<String>,
    /// Paths only: values can contain private provider configuration.
    pub overwrittenPaths: BTreeSet<String>,
}

fn object(value: &Value) -> Result<&Map<String, Value>> {
    value.as_object().ok_or_else(|| {
        Fault::new(
            "model.parameterObject",
            "Native parameters must be a JSON object",
        )
    })
}
fn pointerKey(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}
fn location(name: &str, rule: &Value) -> Result<Vec<String>> {
    match rule.get("at") {
        None => Ok(vec![name.into()]),
        Some(Value::String(path)) if !path.split('.').any(str::is_empty) => {
            Ok(path.split('.').map(str::to_owned).collect())
        }
        _ => Err(Fault::new(
            "model.parameterCatalog",
            "Invalid native parameter path",
        )),
    }
}
fn put(target: &mut Value, keys: &[String], value: Value) -> Result<()> {
    let (key, rest) = keys
        .split_first()
        .ok_or_else(|| Fault::new("model.parameterCatalog", "Empty native parameter path"))?;
    let node = target.as_object_mut().ok_or_else(|| {
        Fault::new(
            "model.parameterConflict",
            "Parameter path crosses a non-object",
        )
    })?;
    if rest.is_empty() {
        node.insert(key.clone(), value);
    } else {
        put(
            node.entry(key.clone()).or_insert_with(|| json!({})),
            rest,
            value,
        )?;
    }
    Ok(())
}

fn checkType(name: &str, value: &Value, rule: &Value) -> Result<()> {
    let valid = match rule["kind"].as_str() {
        Some("number") => {
            value.is_number()
                && (rule["integer"] != true
                    || value.as_f64().is_some_and(|number| number.fract() == 0.0))
        }
        Some("boolean") => value.is_boolean(),
        Some("text" | "enum") => value.is_string(),
        Some("list" | "set") => value
            .as_array()
            .is_some_and(|items| items.iter().all(Value::is_string)),
        Some("ints") => value.as_array().is_some_and(|items| {
            items
                .iter()
                .all(|value| value.as_f64().is_some_and(|number| number.fract() == 0.0))
        }),
        Some("bias") => value
            .as_object()
            .is_some_and(|object| object.values().all(Value::is_number)),
        _ => {
            return Err(Fault::new(
                "model.parameterCatalog",
                "Unknown catalog rule kind",
            ));
        }
    };
    if !valid {
        return Err(Fault::new(
            "model.parameterType",
            "Form parameter has the wrong JSON type",
        )
        .param("parameter", name));
    }
    Ok(())
}
fn advisory(value: &Value, rule: &Value) -> bool {
    if let Some(number) = value.as_f64()
        && (rule["min"].as_f64().is_some_and(|min| number < min)
            || rule["max"].as_f64().is_some_and(|max| number > max))
    {
        return true;
    }
    if let Some(choices) = rule["values"].as_array() {
        return value.as_array().map_or_else(
            || !choices.contains(value),
            |values| values.iter().any(|value| !choices.contains(value)),
        );
    }
    let length = value
        .as_str()
        .map(|text| text.chars().count())
        .or_else(|| value.as_array().map(Vec::len));
    length.is_some_and(|count| rule["max"].as_u64().is_some_and(|max| count as u64 > max))
}

/// `api_catalog` is one API's catalog object, so extensions can supply their own.
pub fn plan(apiCatalog: &Value, aliases: &Value, native: &Value) -> Result<ParameterPlan> {
    let rules = object(&apiCatalog["parameters"])?;
    let aliases = object(aliases)?;
    object(native)?;
    let mut result = ParameterPlan {
        fields: json!({}),
        native: native.clone(),
        adapterParameters: Map::new(),
        advisoryParameters: BTreeSet::new(),
        betas: vec![],
    };
    for (name, value) in aliases {
        if let Some(rule) = rules.get(name) {
            checkType(name, value, rule)?;
            if advisory(value, rule) {
                result.advisoryParameters.insert(name.clone());
            }
            if let Some(extra) = rule.get("also") {
                for (path, value) in object(extra)? {
                    let keys = location(path, &json!({"at":path}))?;
                    put(&mut result.fields, &keys, value.clone())?;
                }
            }
        }
    }
    for (name, value) in aliases {
        let Some(rule) = rules.get(name) else {
            result.fields[name] = value.clone();
            result.advisoryParameters.insert(name.clone());
            continue;
        };
        if rule.get("at") == Some(&Value::Bool(false)) {
            result.adapterParameters.insert(name.clone(), value.clone());
            continue;
        }
        let key = value
            .as_str()
            .map(str::to_owned)
            // A non-string alias value selects its map entry by its JSON spelling.
            .unwrap_or_else(|| value.to_string());
        let wire = rule
            .get("map")
            .and_then(|map| map.get(&key))
            // A value without a catalog mapping is sent as written.
            .unwrap_or(value);
        let keys = location(name, rule)?;
        put(&mut result.fields, &keys, wire.clone())?;
        let beta = rule.get("beta").and_then(|beta| {
            beta.as_str()
                .or_else(|| beta.get(&key).and_then(Value::as_str))
        });
        if let Some(beta) = beta {
            result.betas.push(BetaRequirement {
                name: beta.into(),
                value: wire.clone(),
                pointer: format!(
                    "/{}",
                    keys.iter()
                        .map(|key| pointerKey(key))
                        .collect::<Vec<_>>()
                        .join("/")
                ),
            });
        }
    }
    Ok(result)
}

impl ParameterPlan {
    /// Provider assemblers return the exact consumed keys and their native body.
    /// A transport must never send only `fields` while ignoring pending settings.
    pub fn finish(
        self,
        consumed: &BTreeSet<String>,
        assembled: Value,
        assemblyBetas: Vec<BetaRequirement>,
    ) -> Result<ParameterLayer> {
        let expected: BTreeSet<_> = self.adapterParameters.keys().cloned().collect();
        if expected != *consumed {
            return Err(Fault::new(
                "model.parameterAssembly",
                "Provider-specific parameters require complete native assembly",
            ));
        }
        object(&assembled)?;
        let mut body = self.fields;
        merge(&mut body, &assembled, "", &mut BTreeSet::new());
        merge(&mut body, &self.native, "", &mut BTreeSet::new());
        let mut betas = self.betas;
        betas.extend(assemblyBetas);
        // Do not carry requirements for values already superseded in this layer.
        betas.retain(|beta| body.pointer(&beta.pointer) == Some(&beta.value));
        Ok(ParameterLayer {
            body,
            remove: vec![],
            betas,
        })
    }
}

fn merge(base: &mut Value, extra: &Value, path: &str, changed: &mut BTreeSet<String>) {
    if let (Some(baseObject), Some(extraObject)) = (base.as_object_mut(), extra.as_object()) {
        for (key, value) in extraObject {
            let child = format!("{path}/{}", pointerKey(key));
            match baseObject.get_mut(key) {
                Some(previous) => merge(previous, value, &child, changed),
                None => {
                    baseObject.insert(key.clone(), value.clone());
                }
            }
        }
    } else {
        if base != extra {
            changed.insert(path.to_owned());
        }
        *base = extra.clone();
    }
}

fn remove(body: &mut Value, pointer: &str) -> Result<()> {
    let fault = || {
        Fault::new(
            "model.parameterRemove",
            "Parameter removal requires an existing JSON Pointer",
        )
    };
    if !pointer.starts_with('/') {
        return Err(fault());
    }
    let mut chars = pointer.chars();
    while let Some(character) = chars.next() {
        if character == '~' && !matches!(chars.next(), Some('0' | '1')) {
            return Err(fault());
        }
    }
    let (parent, key) = pointer.rsplit_once('/').ok_or_else(fault)?;
    let key = key.replace("~1", "/").replace("~0", "~");
    let target = body.pointer_mut(parent).ok_or_else(fault)?;
    match target {
        Value::Object(fields) => fields.remove(&key).map(|_| ()).ok_or_else(fault),
        Value::Array(items) => {
            let index: usize = key.parse().map_err(|_| fault())?;
            if index >= items.len() || index.to_string() != key {
                return Err(fault());
            }
            items.remove(index);
            Ok(())
        }
        _ => Err(fault()),
    }
}

/// Ordered instance, Recipe and Run layers. Null is a value, never deletion.
pub fn compose(layers: &[ParameterLayer]) -> Result<EffectiveParameters> {
    let mut result = EffectiveParameters {
        body: json!({}),
        betas: BTreeSet::new(),
        overwrittenPaths: BTreeSet::new(),
    };
    let mut requirements: Vec<&BetaRequirement> = vec![];
    for layer in layers {
        object(&layer.body)?;
        for path in &layer.remove {
            remove(&mut result.body, path)?;
            result.overwrittenPaths.insert(path.clone());
        }
        merge(
            &mut result.body,
            &layer.body,
            "",
            &mut result.overwrittenPaths,
        );
        // Drop overridden requirements now, even if a later layer reuses the value.
        requirements.retain(|requirement| {
            result.body.pointer(&requirement.pointer) == Some(&requirement.value)
        });
        requirements.extend(
            layer
                .betas
                .iter()
                .filter(|beta| result.body.pointer(&beta.pointer) == Some(&beta.value)),
        );
    }
    result.betas = requirements
        .into_iter()
        .map(|requirement| requirement.name.clone())
        .collect();
    Ok(result)
}
