//! Model Recipe controls: named, typed knobs a client may set. A Recipe
//! declares each control and the native fragment its values contribute; the
//! Runtime validates client values against the declaration and compiles them
//! into one parameter layer above the Recipe's own parameters.
use crate::{Fault, Result};
use ArmillaryProtocol::{ModelControl, ModelControlContract};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Control values by name, as a Session, Run or call states them.
pub type ControlValues = BTreeMap<String, Value>;
/// The controls a Recipe declares.
pub type ControlDeclarations = BTreeMap<String, ModelControl>;

fn declarationFault(name: &str, message: &str) -> Fault {
    Fault::new("controls.declarationInvalid", message).param("control", name)
}
fn valueFault(code: &str, name: &str, message: &str) -> Fault {
    Fault::new(code, message).param("pointer", format!("/controls/{name}"))
}

fn pointer(path: &str) -> Option<Vec<String>> {
    let rest = path.strip_prefix('/')?;
    let mut keys = Vec::new();
    for segment in rest.split('/') {
        let mut key = String::new();
        let mut chars = segment.chars();
        while let Some(character) = chars.next() {
            match (character, character == '~') {
                (_, true) => match chars.next() {
                    Some('0') => key.push('~'),
                    Some('1') => key.push('/'),
                    _ => return None,
                },
                (character, false) => key.push(character),
            }
        }
        keys.push(key);
    }
    Some(keys)
}

/// The leaf paths a fragment writes, as key lists.
fn leaves(value: &Value, prefix: &mut Vec<String>, found: &mut Vec<Vec<String>>) {
    match value.as_object().filter(|fields| !fields.is_empty()) {
        Some(fields) => {
            for (key, item) in fields {
                prefix.push(key.clone());
                leaves(item, prefix, found);
                prefix.pop();
            }
        }
        None => found.push(prefix.clone()),
    }
}

/// Every native fragment a control can contribute.
fn fragments(control: &ModelControl) -> Vec<Value> {
    match control {
        ModelControl::Enum(control) => control.native.values().map(|item| json!(item)).collect(),
        ModelControl::Boolean(control) => vec![json!(control.whenTrue), json!(control.whenFalse)],
        ModelControl::Number(control) => vec![at(&control.path, json!(control.default))],
        ModelControl::Integer(control) => vec![at(&control.path, json!(control.default as i64))],
    }
}

/// A fragment holding `value` at the JSON Pointer `path`.
fn at(path: &str, value: Value) -> Value {
    // Declarations are admitted with valid pointers; an invalid one writes nothing.
    let Some(keys) = pointer(path) else {
        return json!({});
    };
    keys.into_iter()
        .rev()
        .fold(value, |inner, key| json!({ key: inner }))
}

fn bounds(name: &str, minimum: f64, maximum: f64, default: f64, integral: bool) -> Result<()> {
    let finite = [minimum, maximum, default]
        .iter()
        .all(|value| value.is_finite());
    if !finite || minimum > maximum || default < minimum || default > maximum {
        return Err(declarationFault(
            name,
            "Control bounds must be finite and contain the default",
        ));
    }
    if integral
        && [minimum, maximum, default]
            .iter()
            .any(|value| value.fract() != 0.0)
    {
        return Err(declarationFault(
            name,
            "Integer control bounds and default must be integers",
        ));
    }
    Ok(())
}

/// Admits a Recipe's control declarations: defaults inside their bounds,
/// one native fragment per enum value, valid pointers, and no two controls
/// writing the same or an enclosing native path.
pub fn validateDeclarations(declarations: &ControlDeclarations) -> Result<()> {
    let mut written: Vec<(String, Vec<String>)> = Vec::new();
    for (name, control) in declarations {
        match control {
            ModelControl::Enum(control) => {
                let values: BTreeSet<_> = control.values.iter().collect();
                if !values.contains(&control.default)
                    || control.native.keys().collect::<BTreeSet<_>>() != values
                {
                    return Err(declarationFault(
                        name,
                        "Enum control needs its default among its values and one native fragment per value",
                    ));
                }
            }
            ModelControl::Boolean(_) => {}
            ModelControl::Number(control) => {
                bounds(
                    name,
                    control.minimum,
                    control.maximum,
                    control.default,
                    false,
                )?;
                pointer(&control.path)
                    .ok_or_else(|| declarationFault(name, "Control path must be a JSON Pointer"))?;
            }
            ModelControl::Integer(control) => {
                bounds(
                    name,
                    control.minimum,
                    control.maximum,
                    control.default,
                    true,
                )?;
                pointer(&control.path)
                    .ok_or_else(|| declarationFault(name, "Control path must be a JSON Pointer"))?;
            }
        }
        let mut paths = Vec::new();
        for fragment in fragments(control) {
            leaves(&fragment, &mut Vec::new(), &mut paths);
        }
        for path in paths.iter().filter(|path| !path.is_empty()) {
            if let Some((other, _)) = written.iter().find(|(other, seen)| {
                other != name && (seen.starts_with(path) || path.starts_with(seen))
            }) {
                return Err(
                    declarationFault(name, "Two controls write the same native path")
                        .param("other", other.clone()),
                );
            }
            written.push((name.clone(), path.clone()));
        }
    }
    Ok(())
}

/// Admits client values: every name declared, every value within its control.
pub fn validateValues(
    declarations: Option<&ControlDeclarations>,
    values: &ControlValues,
) -> Result<()> {
    for (name, value) in values {
        let control = declarations
            .and_then(|declared| declared.get(name))
            .ok_or_else(|| {
                valueFault(
                    "controls.unknown",
                    name,
                    "The model declares no such control",
                )
            })?;
        let admitted = match control {
            ModelControl::Enum(control) => value
                .as_str()
                .is_some_and(|text| control.values.iter().any(|item| item == text)),
            ModelControl::Boolean(_) => value.is_boolean(),
            ModelControl::Number(control) => value
                .as_f64()
                .is_some_and(|number| number >= control.minimum && number <= control.maximum),
            ModelControl::Integer(control) => value.as_f64().is_some_and(|number| {
                number.fract() == 0.0 && number >= control.minimum && number <= control.maximum
            }),
        };
        if !admitted {
            return Err(valueFault(
                "controls.invalid",
                name,
                "Control value is outside its declared kind or bounds",
            ));
        }
    }
    Ok(())
}

fn merge(target: &mut Map<String, Value>, fragment: &Value) {
    for (key, value) in fragment.as_object().into_iter().flatten() {
        match (target.get_mut(key), value) {
            (Some(Value::Object(existing)), Value::Object(_)) => merge(existing, value),
            _ => {
                target.insert(key.clone(), value.clone());
            }
        }
    }
}

/// The native parameters of the stated values, each undeclared value taking
/// its control's default. Integer controls write JSON integers.
pub fn compile(
    declarations: Option<&ControlDeclarations>,
    values: Option<&ControlValues>,
) -> Result<Map<String, Value>> {
    // Values for controls the Recipe does not declare belong to other layers.
    let values = values.map(|values| declaredOnly(declarations, values));
    let values = values.as_ref();
    if let Some(values) = values {
        validateValues(declarations, values)?;
    }
    let mut parameters = Map::new();
    for (name, control) in declarations.into_iter().flatten() {
        // An unstated control takes its declared default.
        let value = match values.and_then(|values| values.get(name)) {
            Some(value) => value.clone(),
            None => default(control),
        };
        let fragment = match control {
            ModelControl::Enum(control) => match value.as_str() {
                Some(chosen) => json!(control.native[chosen]),
                None => json!({}),
            },
            ModelControl::Boolean(control) if value == json!(true) => json!(control.whenTrue),
            ModelControl::Boolean(control) => json!(control.whenFalse),
            ModelControl::Number(control) => at(&control.path, value),
            ModelControl::Integer(control) => match value.as_f64() {
                Some(number) => at(&control.path, json!(number as i64)),
                None => json!({}),
            },
        };
        merge(&mut parameters, &fragment);
    }
    Ok(parameters)
}

/// A control's declared default as a value.
fn default(control: &ModelControl) -> Value {
    match control {
        ModelControl::Enum(control) => json!(control.default),
        ModelControl::Boolean(control) => json!(control.default),
        ModelControl::Number(control) => json!(control.default),
        ModelControl::Integer(control) => json!(control.default as i64),
    }
}

/// One value set per distinct value each control can take at its edges,
/// the others at their defaults: the inputs a publication preflight compiles.
pub fn variants(declarations: &ControlDeclarations) -> Vec<ControlValues> {
    let mut found = vec![ControlValues::new()];
    for (name, control) in declarations {
        let values: Vec<Value> = match control {
            ModelControl::Enum(control) => {
                control.values.iter().map(|value| json!(value)).collect()
            }
            ModelControl::Boolean(_) => vec![json!(true), json!(false)],
            ModelControl::Number(control) => vec![json!(control.minimum), json!(control.maximum)],
            ModelControl::Integer(control) => {
                vec![json!(control.minimum as i64), json!(control.maximum as i64)]
            }
        };
        found.extend(
            values
                .into_iter()
                .map(|value| ControlValues::from([(name.clone(), value)])),
        );
    }
    found
}

/// The controls as clients see them, without native mappings.
pub fn contract(declarations: &ControlDeclarations) -> BTreeMap<String, ModelControlContract> {
    declarations
        .iter()
        .map(|(name, control)| {
            let seen = match control {
                ModelControl::Enum(control) => ModelControlContract {
                    candidates: None,
                    maxItems: None,
                    native: None,
                    kind: "enum".into(),
                    values: Some(control.values.clone()),
                    minimum: None,
                    maximum: None,
                    default: json!(control.default),
                    description: control.description.clone(),
                },
                ModelControl::Boolean(control) => ModelControlContract {
                    candidates: None,
                    maxItems: None,
                    native: None,
                    kind: "boolean".into(),
                    values: None,
                    minimum: None,
                    maximum: None,
                    default: json!(control.default),
                    description: control.description.clone(),
                },
                ModelControl::Number(control) => ModelControlContract {
                    candidates: None,
                    maxItems: None,
                    native: None,
                    kind: "number".into(),
                    values: None,
                    minimum: Some(control.minimum),
                    maximum: Some(control.maximum),
                    default: json!(control.default),
                    description: control.description.clone(),
                },
                ModelControl::Integer(control) => ModelControlContract {
                    candidates: None,
                    maxItems: None,
                    native: None,
                    kind: "integer".into(),
                    values: None,
                    minimum: Some(control.minimum),
                    maximum: Some(control.maximum),
                    default: json!(control.default as i64),
                    description: control.description.clone(),
                },
            };
            (name.clone(), seen)
        })
        .collect()
}

/// The digest Route publication records for its candidates' common contract.
pub fn contractDigest(declarations: &ControlDeclarations) -> String {
    crate::StableJson::digest(&contract(declarations))
}

/// The effective values of a main-model turn, by precedence: the Agent
/// Recipe's pinned controls, then the Run's, then the Session's.
pub fn effective(
    pinned: Option<&ControlValues>,
    run: Option<&ControlValues>,
    session: Option<&ControlValues>,
) -> ControlValues {
    let mut values = ControlValues::new();
    for layer in [session, run, pinned].into_iter().flatten() {
        values.extend(
            layer
                .iter()
                .map(|(name, value)| (name.clone(), value.clone())),
        );
    }
    values
}

/// The values among `values` that `declarations` declare.
pub fn declaredOnly(
    declarations: Option<&ControlDeclarations>,
    values: &ControlValues,
) -> ControlValues {
    values
        .iter()
        .filter(|(name, _)| declarations.is_some_and(|declared| declared.contains_key(*name)))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// Standard controls and the native catalog parameters that implement them,
/// first match wins.
pub const STANDARD: &[(&str, &[&str])] = &[
    ("temperature", &["temperature"]),
    ("topP", &["top_p"]),
    ("topK", &["top_k"]),
    ("minP", &["min_p"]),
    ("maxOutputTokens", &["max_output_tokens", "max_tokens"]),
    (
        "reasoningEffort",
        &["reasoning_effort", "effort", "thinking_level"],
    ),
    ("seed", &["seed"]),
    ("stop", &["stop", "stop_sequences"]),
    ("presencePenalty", &["presence_penalty"]),
    ("frequencyPenalty", &["frequency_penalty"]),
    ("repetitionPenalty", &["repetition_penalty"]),
];
/// The standard control that sets the output limit; the Runtime applies it to
/// the output budget instead of the request body.
pub const OUTPUT_LIMIT: &str = "maxOutputTokens";

/// The standard controls a driver's parameter catalog supports, with the
/// catalog's ranges; `maxOutputTokens` is bounded by the binding's output
/// limit. Each has a null default.
pub fn standard(
    catalog: Option<&Value>,
    model: &str,
    maxOutputTokens: u64,
) -> BTreeMap<String, ModelControlContract> {
    let Some(parameters) = catalog.and_then(|catalog| catalog["parameters"].as_object()) else {
        return BTreeMap::new();
    };
    let api = catalog
        .and_then(|catalog| catalog["id"].as_str())
        .unwrap_or("");
    let mut found = BTreeMap::new();
    for (name, natives) in STANDARD {
        if refused(api, model, name) {
            continue;
        }
        let Some((native, rule)) = natives
            .iter()
            .find_map(|native| Some((*native, parameters.get(*native)?)))
        else {
            continue;
        };
        let mut seen = ModelControlContract {
            kind: String::new(),
            values: None,
            minimum: rule["min"].as_f64(),
            maximum: rule["max"].as_f64(),
            default: Value::Null,
            description: None,
            maxItems: None,
            native: Some(native.into()),
            candidates: None,
        };
        match rule["kind"].as_str() {
            Some("number") if rule["integer"] == true => seen.kind = "integer".into(),
            Some("number") => seen.kind = "number".into(),
            Some("enum") => {
                seen.kind = "enum".into();
                seen.values = rule["values"].as_array().map(|values| {
                    values
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                });
                seen.minimum = None;
                seen.maximum = None;
            }
            Some("list") => {
                seen.kind = "list".into();
                seen.maxItems = Some(rule["max"].as_u64().unwrap_or(16).clamp(1, 16));
                seen.minimum = None;
                seen.maximum = None;
            }
            _ => continue,
        }
        if *name == OUTPUT_LIMIT {
            seen.minimum = Some(1.0);
            seen.maximum = Some(seen.maximum.unwrap_or(f64::MAX).min(maxOutputTokens as f64));
        }
        found.insert((*name).to_owned(), seen);
    }
    found
}

/// Models that answer 400 to a standard control their API's catalog lists:
/// catalog API, model ID prefixes, controls. OpenAI reasoning models take no
/// sampling parameters; their `-chat` variants do.
const REFUSED: &[(&str, &[&str], &[&str])] = &[(
    "OpenAI",
    &["gpt-5", "gpt-6", "o1", "o3", "o4"],
    &["temperature", "topP"],
)];

fn refused(api: &str, model: &str, control: &str) -> bool {
    REFUSED.iter().any(|(owner, prefixes, controls)| {
        *owner == api
            && controls.contains(&control)
            && prefixes.iter().any(|prefix| model.starts_with(prefix))
            && !model.contains("-chat")
    })
}

/// One candidate's controls: its driver's standard controls, replaced by the
/// Recipe's own controls of the same name.
pub fn candidate(
    standard: BTreeMap<String, ModelControlContract>,
    declarations: Option<&ControlDeclarations>,
) -> BTreeMap<String, ModelControlContract> {
    let mut found = standard;
    if let Some(declarations) = declarations {
        found.extend(contract(declarations));
    }
    found
}

/// The controls a Session or Route offers: the union of its candidates'
/// controls less those the Agent Recipe pins. A control some candidates lack
/// lists the candidates that apply it; ranges and choices widen to cover
/// every candidate.
pub fn offered(
    candidates: Vec<(String, BTreeMap<String, ModelControlContract>)>,
    pinned: Option<&ControlValues>,
) -> BTreeMap<String, ModelControlContract> {
    let total = candidates.len();
    let mut found: BTreeMap<String, (ModelControlContract, Vec<String>)> = BTreeMap::new();
    for (binding, controls) in candidates {
        for (name, control) in controls {
            match found.get_mut(&name) {
                None => {
                    found.insert(name, (control, vec![binding.clone()]));
                }
                Some((seen, holders)) => {
                    if !holders.contains(&binding) {
                        holders.push(binding.clone());
                    }
                    if seen.kind != control.kind {
                        continue;
                    }
                    seen.minimum = match (seen.minimum, control.minimum) {
                        (Some(left), Some(right)) => Some(left.min(right)),
                        (left, right) => left.or(right),
                    };
                    seen.maximum = match (seen.maximum, control.maximum) {
                        (Some(left), Some(right)) => Some(left.max(right)),
                        (left, right) => left.or(right),
                    };
                    seen.maxItems = seen.maxItems.max(control.maxItems);
                    if let (Some(values), Some(more)) = (&mut seen.values, control.values) {
                        for value in more {
                            if !values.contains(&value) {
                                values.push(value);
                            }
                        }
                    }
                    if seen.native != control.native {
                        seen.native = None;
                    }
                }
            }
        }
    }
    for name in pinned.into_iter().flatten().map(|(name, _)| name) {
        found.remove(name);
    }
    found
        .into_iter()
        .map(|(name, (mut control, holders))| {
            if total > 1 && holders.len() < total {
                control.candidates = Some(holders);
            }
            (name, control)
        })
        .collect()
}

/// Whether `value` is admitted by `control`.
pub fn admits(control: &ModelControlContract, value: &Value) -> bool {
    let within = |number: f64| {
        control.minimum.is_none_or(|minimum| number >= minimum)
            && control.maximum.is_none_or(|maximum| number <= maximum)
    };
    match control.kind.as_str() {
        "enum" => value
            .as_str()
            .is_some_and(|text| control.values.iter().flatten().any(|item| item == text)),
        "boolean" => value.is_boolean(),
        "number" => value.as_f64().is_some_and(within),
        "integer" => value
            .as_f64()
            .is_some_and(|number| number.fract() == 0.0 && within(number)),
        "list" => value.as_array().is_some_and(|items| {
            items.len() as u64 <= control.maxItems.unwrap_or(16)
                && items
                    .iter()
                    .all(|item| item.as_str().is_some_and(|text| !text.is_empty()))
        }),
        _ => false,
    }
}

/// Admits client values against the offered controls.
pub fn validateOffered(
    offered: &BTreeMap<String, ModelControlContract>,
    values: &ControlValues,
) -> Result<()> {
    for (name, value) in values {
        let control = offered.get(name).ok_or_else(|| {
            valueFault("controls.unknown", name, "The model offers no such control")
        })?;
        if !admits(control, value) {
            return Err(valueFault(
                "controls.invalid",
                name,
                "Control value is outside its kind or bounds",
            ));
        }
    }
    Ok(())
}
