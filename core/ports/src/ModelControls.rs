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

fn DeclarationFault(Name: &str, Message: &str) -> Fault {
    Fault::New("Controls.DeclarationInvalid", Message).Param("Control", Name)
}
fn ValueFault(Code: &str, Name: &str, Message: &str) -> Fault {
    Fault::New(Code, Message).Param("Pointer", format!("/Controls/{Name}"))
}

fn Pointer(Path: &str) -> Option<Vec<String>> {
    let Rest = Path.strip_prefix('/')?;
    let mut Keys = Vec::new();
    for Segment in Rest.split('/') {
        let mut Key = String::new();
        let mut Chars = Segment.chars();
        while let Some(Character) = Chars.next() {
            match (Character, Character == '~') {
                (_, true) => match Chars.next() {
                    Some('0') => Key.push('~'),
                    Some('1') => Key.push('/'),
                    _ => return None,
                },
                (Character, false) => Key.push(Character),
            }
        }
        Keys.push(Key);
    }
    Some(Keys)
}

/// The leaf paths a fragment writes, as key lists.
fn Leaves(Value: &Value, Prefix: &mut Vec<String>, Found: &mut Vec<Vec<String>>) {
    match Value.as_object().filter(|Fields| !Fields.is_empty()) {
        Some(Fields) => {
            for (Key, Item) in Fields {
                Prefix.push(Key.clone());
                Leaves(Item, Prefix, Found);
                Prefix.pop();
            }
        }
        None => Found.push(Prefix.clone()),
    }
}

/// Every native fragment a control can contribute.
fn Fragments(Control: &ModelControl) -> Vec<Value> {
    match Control {
        ModelControl::Enum(Control) => Control.Native.values().map(|Item| json!(Item)).collect(),
        ModelControl::Boolean(Control) => vec![json!(Control.WhenTrue), json!(Control.WhenFalse)],
        ModelControl::Number(Control) => vec![At(&Control.Path, json!(Control.Default))],
        ModelControl::Integer(Control) => vec![At(&Control.Path, json!(Control.Default as i64))],
    }
}

/// A fragment holding `value` at the JSON Pointer `path`.
fn At(Path: &str, Value: Value) -> Value {
    // Declarations are admitted with valid pointers; an invalid one writes nothing.
    let Some(Keys) = Pointer(Path) else {
        return json!({});
    };
    Keys.into_iter()
        .rev()
        .fold(Value, |Inner, Key| json!({ Key: Inner }))
}

fn Bounds(Name: &str, Minimum: f64, Maximum: f64, Default: f64, Integral: bool) -> Result<()> {
    let Finite = [Minimum, Maximum, Default]
        .iter()
        .all(|Value| Value.is_finite());
    if !Finite || Minimum > Maximum || Default < Minimum || Default > Maximum {
        return Err(DeclarationFault(
            Name,
            "Control bounds must be finite and contain the default",
        ));
    }
    if Integral
        && [Minimum, Maximum, Default]
            .iter()
            .any(|Value| Value.fract() != 0.0)
    {
        return Err(DeclarationFault(
            Name,
            "Integer control bounds and default must be integers",
        ));
    }
    Ok(())
}

/// Admits a Recipe's control declarations: defaults inside their bounds,
/// one native fragment per enum value, valid pointers, and no two controls
/// writing the same or an enclosing native path.
pub fn ValidateDeclarations(Declarations: &ControlDeclarations) -> Result<()> {
    let mut Written: Vec<(String, Vec<String>)> = Vec::new();
    for (Name, Control) in Declarations {
        match Control {
            ModelControl::Enum(Control) => {
                let Values: BTreeSet<_> = Control.Values.iter().collect();
                if !Values.contains(&Control.Default)
                    || Control.Native.keys().collect::<BTreeSet<_>>() != Values
                {
                    return Err(DeclarationFault(
                        Name,
                        "Enum control needs its default among its values and one native fragment per value",
                    ));
                }
            }
            ModelControl::Boolean(_) => {}
            ModelControl::Number(Control) => {
                Bounds(
                    Name,
                    Control.Minimum,
                    Control.Maximum,
                    Control.Default,
                    false,
                )?;
                Pointer(&Control.Path)
                    .ok_or_else(|| DeclarationFault(Name, "Control path must be a JSON Pointer"))?;
            }
            ModelControl::Integer(Control) => {
                Bounds(
                    Name,
                    Control.Minimum,
                    Control.Maximum,
                    Control.Default,
                    true,
                )?;
                Pointer(&Control.Path)
                    .ok_or_else(|| DeclarationFault(Name, "Control path must be a JSON Pointer"))?;
            }
        }
        let mut Paths = Vec::new();
        for Fragment in Fragments(Control) {
            Leaves(&Fragment, &mut Vec::new(), &mut Paths);
        }
        for Path in Paths.iter().filter(|Path| !Path.is_empty()) {
            if let Some((Other, _)) = Written.iter().find(|(Other, Seen)| {
                Other != Name && (Seen.starts_with(Path) || Path.starts_with(Seen))
            }) {
                return Err(
                    DeclarationFault(Name, "Two controls write the same native path")
                        .Param("Other", Other.clone()),
                );
            }
            Written.push((Name.clone(), Path.clone()));
        }
    }
    Ok(())
}

/// Admits client values: every name declared, every value within its control.
pub fn ValidateValues(
    Declarations: Option<&ControlDeclarations>,
    Values: &ControlValues,
) -> Result<()> {
    for (Name, Value) in Values {
        let Control = Declarations
            .and_then(|Declared| Declared.get(Name))
            .ok_or_else(|| {
                ValueFault(
                    "Controls.Unknown",
                    Name,
                    "The model declares no such control",
                )
            })?;
        let Admitted = match Control {
            ModelControl::Enum(Control) => Value
                .as_str()
                .is_some_and(|Text| Control.Values.iter().any(|Item| Item == Text)),
            ModelControl::Boolean(_) => Value.is_boolean(),
            ModelControl::Number(Control) => Value
                .as_f64()
                .is_some_and(|Number| Number >= Control.Minimum && Number <= Control.Maximum),
            ModelControl::Integer(Control) => Value.as_f64().is_some_and(|Number| {
                Number.fract() == 0.0 && Number >= Control.Minimum && Number <= Control.Maximum
            }),
        };
        if !Admitted {
            return Err(ValueFault(
                "Controls.Invalid",
                Name,
                "Control value is outside its declared kind or bounds",
            ));
        }
    }
    Ok(())
}

fn Merge(Target: &mut Map<String, Value>, Fragment: &Value) {
    for (Key, Value) in Fragment.as_object().into_iter().flatten() {
        match (Target.get_mut(Key), Value) {
            (Some(Value::Object(Existing)), Value::Object(_)) => Merge(Existing, Value),
            _ => {
                Target.insert(Key.clone(), Value.clone());
            }
        }
    }
}

/// The native parameters of the stated values, each undeclared value taking
/// its control's default. Integer controls write JSON integers.
pub fn Compile(
    Declarations: Option<&ControlDeclarations>,
    Values: Option<&ControlValues>,
) -> Result<Map<String, Value>> {
    // Values for controls the Recipe does not declare belong to other layers.
    let Values = Values.map(|Values| DeclaredOnly(Declarations, Values));
    let Values = Values.as_ref();
    if let Some(Values) = Values {
        ValidateValues(Declarations, Values)?;
    }
    let mut Parameters = Map::new();
    for (Name, Control) in Declarations.into_iter().flatten() {
        // An unstated control takes its declared default.
        let Value = match Values.and_then(|Values| Values.get(Name)) {
            Some(Value) => Value.clone(),
            None => Default(Control),
        };
        let Fragment = match Control {
            ModelControl::Enum(Control) => match Value.as_str() {
                Some(Chosen) => json!(Control.Native[Chosen]),
                None => json!({}),
            },
            ModelControl::Boolean(Control) if Value == json!(true) => json!(Control.WhenTrue),
            ModelControl::Boolean(Control) => json!(Control.WhenFalse),
            ModelControl::Number(Control) => At(&Control.Path, Value),
            ModelControl::Integer(Control) => match Value.as_f64() {
                Some(Number) => At(&Control.Path, json!(Number as i64)),
                None => json!({}),
            },
        };
        Merge(&mut Parameters, &Fragment);
    }
    Ok(Parameters)
}

/// A control's declared default as a value.
fn Default(Control: &ModelControl) -> Value {
    match Control {
        ModelControl::Enum(Control) => json!(Control.Default),
        ModelControl::Boolean(Control) => json!(Control.Default),
        ModelControl::Number(Control) => json!(Control.Default),
        ModelControl::Integer(Control) => json!(Control.Default as i64),
    }
}

/// One value set per distinct value each control can take at its edges,
/// the others at their defaults: the inputs a publication preflight compiles.
pub fn Variants(Declarations: &ControlDeclarations) -> Vec<ControlValues> {
    let mut Found = vec![ControlValues::new()];
    for (Name, Control) in Declarations {
        let Values: Vec<Value> = match Control {
            ModelControl::Enum(Control) => {
                Control.Values.iter().map(|Value| json!(Value)).collect()
            }
            ModelControl::Boolean(_) => vec![json!(true), json!(false)],
            ModelControl::Number(Control) => vec![json!(Control.Minimum), json!(Control.Maximum)],
            ModelControl::Integer(Control) => {
                vec![json!(Control.Minimum as i64), json!(Control.Maximum as i64)]
            }
        };
        Found.extend(
            Values
                .into_iter()
                .map(|Value| ControlValues::from([(Name.clone(), Value)])),
        );
    }
    Found
}

/// The controls as clients see them, without native mappings.
pub fn Contract(Declarations: &ControlDeclarations) -> BTreeMap<String, ModelControlContract> {
    Declarations
        .iter()
        .map(|(Name, Control)| {
            let Seen = match Control {
                ModelControl::Enum(Control) => ModelControlContract {
                    Candidates: None,
                    MaxItems: None,
                    Native: None,
                    Kind: "Enum".into(),
                    Values: Some(Control.Values.clone()),
                    Minimum: None,
                    Maximum: None,
                    Default: json!(Control.Default),
                    Description: Control.Description.clone(),
                },
                ModelControl::Boolean(Control) => ModelControlContract {
                    Candidates: None,
                    MaxItems: None,
                    Native: None,
                    Kind: "Boolean".into(),
                    Values: None,
                    Minimum: None,
                    Maximum: None,
                    Default: json!(Control.Default),
                    Description: Control.Description.clone(),
                },
                ModelControl::Number(Control) => ModelControlContract {
                    Candidates: None,
                    MaxItems: None,
                    Native: None,
                    Kind: "Number".into(),
                    Values: None,
                    Minimum: Some(Control.Minimum),
                    Maximum: Some(Control.Maximum),
                    Default: json!(Control.Default),
                    Description: Control.Description.clone(),
                },
                ModelControl::Integer(Control) => ModelControlContract {
                    Candidates: None,
                    MaxItems: None,
                    Native: None,
                    Kind: "Integer".into(),
                    Values: None,
                    Minimum: Some(Control.Minimum),
                    Maximum: Some(Control.Maximum),
                    Default: json!(Control.Default as i64),
                    Description: Control.Description.clone(),
                },
            };
            (Name.clone(), Seen)
        })
        .collect()
}

/// The digest Route publication records for its candidates' common contract.
pub fn ContractDigest(Declarations: &ControlDeclarations) -> String {
    crate::StableJson::Digest(&Contract(Declarations))
}

/// The effective values of a main-model turn, by precedence: the Agent
/// Recipe's pinned controls, then the Run's, then the Session's.
pub fn Effective(
    Pinned: Option<&ControlValues>,
    Run: Option<&ControlValues>,
    Session: Option<&ControlValues>,
) -> ControlValues {
    let mut Values = ControlValues::new();
    for Layer in [Session, Run, Pinned].into_iter().flatten() {
        Values.extend(
            Layer
                .iter()
                .map(|(Name, Value)| (Name.clone(), Value.clone())),
        );
    }
    Values
}

/// The values among `values` that `declarations` declare.
pub fn DeclaredOnly(
    Declarations: Option<&ControlDeclarations>,
    Values: &ControlValues,
) -> ControlValues {
    Values
        .iter()
        .filter(|(Name, _)| Declarations.is_some_and(|Declared| Declared.contains_key(*Name)))
        .map(|(Name, Value)| (Name.clone(), Value.clone()))
        .collect()
}

/// Standard controls and the native catalog parameters that implement them,
/// first match wins.
pub const StandardControls: &[(&str, &[&str])] = &[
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
pub const OutputLimit: &str = "maxOutputTokens";

/// The standard controls a driver's parameter catalog supports, with the
/// catalog's ranges; `maxOutputTokens` is bounded by the binding's output
/// limit. Each has a null default.
pub fn Standard(
    Catalog: Option<&Value>,
    Model: &str,
    MaxOutputTokens: u64,
) -> BTreeMap<String, ModelControlContract> {
    let Some(Parameters) = Catalog.and_then(|Catalog| Catalog["Parameters"].as_object()) else {
        return BTreeMap::new();
    };
    let Api = Catalog
        .and_then(|Catalog| Catalog["Id"].as_str())
        .unwrap_or("");
    let mut Found = BTreeMap::new();
    for (Name, Natives) in StandardControls {
        if Refused(Api, Model, Name) {
            continue;
        }
        let Some((Native, Rule)) = Natives
            .iter()
            .find_map(|Native| Some((*Native, Parameters.get(*Native)?)))
        else {
            continue;
        };
        let mut Seen = ModelControlContract {
            Kind: String::new(),
            Values: None,
            Minimum: Rule["min"].as_f64(),
            Maximum: Rule["max"].as_f64(),
            Default: Value::Null,
            Description: None,
            MaxItems: None,
            Native: Some(Native.into()),
            Candidates: None,
        };
        match Rule["kind"].as_str() {
            Some("number") if Rule["integer"] == true => Seen.Kind = "Integer".into(),
            Some("number") => Seen.Kind = "Number".into(),
            Some("enum") => {
                Seen.Kind = "Enum".into();
                Seen.Values = Rule["values"].as_array().map(|Values| {
                    Values
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                });
                Seen.Minimum = None;
                Seen.Maximum = None;
            }
            Some("list") => {
                Seen.Kind = "List".into();
                Seen.MaxItems = Some(
                    (match Rule["max"].as_u64() {
                        Some(Explicit) => Explicit,
                        // Limit the list even if the model omits a bound.
                        None => 16,
                    })
                    .clamp(1, 16),
                );
                Seen.Minimum = None;
                Seen.Maximum = None;
            }
            _ => continue,
        }
        if *Name == OutputLimit {
            Seen.Minimum = Some(1.0);
            Seen.Maximum = Some(
                (match Seen.Maximum {
                    Some(Explicit) => Explicit,
                    // No upper bound was declared.
                    None => f64::MAX,
                })
                .min(MaxOutputTokens as f64),
            );
        }
        Found.insert((*Name).to_owned(), Seen);
    }
    Found
}

/// Models that answer 400 to a standard control their API's catalog lists:
/// catalog API, model ID prefixes, controls. OpenAI reasoning models take no
/// sampling parameters; their `-chat` variants do.
const RefusedControls: &[(&str, &[&str], &[&str])] = &[(
    "OpenAI",
    &["gpt-5", "gpt-6", "o1", "o3", "o4"],
    &["temperature", "topP"],
)];

fn Refused(Api: &str, Model: &str, Control: &str) -> bool {
    RefusedControls.iter().any(|(Owner, Prefixes, Controls)| {
        *Owner == Api
            && Controls.contains(&Control)
            && Prefixes.iter().any(|Prefix| Model.starts_with(Prefix))
            && !Model.contains("-chat")
    })
}

/// One candidate's controls: its driver's standard controls, replaced by the
/// Recipe's own controls of the same name.
pub fn Candidate(
    Standard: BTreeMap<String, ModelControlContract>,
    Declarations: Option<&ControlDeclarations>,
) -> BTreeMap<String, ModelControlContract> {
    let mut Found = Standard;
    if let Some(Declarations) = Declarations {
        Found.extend(Contract(Declarations));
    }
    Found
}

/// The controls a Session or Route offers: the union of its candidates'
/// controls less those the Agent Recipe pins. A control some candidates lack
/// lists the candidates that apply it; ranges and choices widen to cover
/// every candidate.
pub fn Offered(
    Candidates: Vec<(String, BTreeMap<String, ModelControlContract>)>,
    Pinned: Option<&ControlValues>,
) -> BTreeMap<String, ModelControlContract> {
    let Total = Candidates.len();
    let mut Found: BTreeMap<String, (ModelControlContract, Vec<String>)> = BTreeMap::new();
    for (Binding, Controls) in Candidates {
        for (Name, Control) in Controls {
            match Found.get_mut(&Name) {
                None => {
                    Found.insert(Name, (Control, vec![Binding.clone()]));
                }
                Some((Seen, Holders)) => {
                    if !Holders.contains(&Binding) {
                        Holders.push(Binding.clone());
                    }
                    if Seen.Kind != Control.Kind {
                        continue;
                    }
                    Seen.Minimum = match (Seen.Minimum, Control.Minimum) {
                        (Some(Left), Some(Right)) => Some(Left.min(Right)),
                        (Left, Right) => Left.or(Right),
                    };
                    Seen.Maximum = match (Seen.Maximum, Control.Maximum) {
                        (Some(Left), Some(Right)) => Some(Left.max(Right)),
                        (Left, Right) => Left.or(Right),
                    };
                    Seen.MaxItems = Seen.MaxItems.max(Control.MaxItems);
                    if let (Some(Values), Some(More)) = (&mut Seen.Values, Control.Values) {
                        for Value in More {
                            if !Values.contains(&Value) {
                                Values.push(Value);
                            }
                        }
                    }
                    if Seen.Native != Control.Native {
                        Seen.Native = None;
                    }
                }
            }
        }
    }
    for Name in Pinned.into_iter().flatten().map(|(Name, _)| Name) {
        Found.remove(Name);
    }
    Found
        .into_iter()
        .map(|(Name, (mut Control, Holders))| {
            if Total > 1 && Holders.len() < Total {
                Control.Candidates = Some(Holders);
            }
            (Name, Control)
        })
        .collect()
}

/// Whether `value` is admitted by `control`.
pub fn Admits(Control: &ModelControlContract, Value: &Value) -> bool {
    let Within = |Number: f64| {
        Control.Minimum.is_none_or(|Minimum| Number >= Minimum)
            && Control.Maximum.is_none_or(|Maximum| Number <= Maximum)
    };
    match Control.Kind.as_str() {
        "Enum" => Value
            .as_str()
            .is_some_and(|Text| Control.Values.iter().flatten().any(|Item| Item == Text)),
        "Boolean" => Value.is_boolean(),
        "Number" => Value.as_f64().is_some_and(Within),
        "Integer" => Value
            .as_f64()
            .is_some_and(|Number| Number.fract() == 0.0 && Within(Number)),
        "List" => Value.as_array().is_some_and(|Items| {
            Items.len() as u64
                <= (match Control.MaxItems {
                    Some(Explicit) => Explicit,
                    // Limit the list even if the model omits a bound.
                    None => 16,
                })
                && Items
                    .iter()
                    .all(|Item| Item.as_str().is_some_and(|Text| !Text.is_empty()))
        }),
        _ => false,
    }
}

/// Admits client values against the offered controls.
pub fn ValidateOffered(
    Offered: &BTreeMap<String, ModelControlContract>,
    Values: &ControlValues,
) -> Result<()> {
    for (Name, Value) in Values {
        let Control = Offered.get(Name).ok_or_else(|| {
            ValueFault("Controls.Unknown", Name, "The model offers no such control")
        })?;
        if !Admits(Control, Value) {
            return Err(ValueFault(
                "Controls.Invalid",
                Name,
                "Control value is outside its kind or bounds",
            ));
        }
    }
    Ok(())
}
