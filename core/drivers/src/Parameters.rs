//! Native parameter planning, independent of transport or Agent execution mode.
//! Catalogs describe forms; native JSON is never restricted to catalog keys.
use ArmillaryServerPorts::{Fault, Result};
use serde_json::{Map, Value, json};
use std::{collections::BTreeSet, sync::OnceLock};

pub fn Catalog() -> &'static Value {
    static Catalog: OnceLock<Value> = OnceLock::new();
    Catalog.get_or_init(|| {
        serde_json::from_str(include_str!("../catalogs/tabularium.json"))
            .expect("bundled parameter catalog must be valid JSON")
    })
}

#[derive(Clone, Debug)]
pub struct BetaRequirement {
    pub Name: String,
    pub Pointer: String,
    pub Value: Value,
}

/// Pending adapter fields must be explicitly consumed before this becomes a layer.
#[derive(Debug)]
pub struct ParameterPlan {
    pub Fields: Value,
    pub Native: Value,
    pub AdapterParameters: Map<String, Value>,
    pub AdvisoryParameters: BTreeSet<String>,
    Betas: Vec<BetaRequirement>,
}

#[derive(Debug)]
pub struct ParameterLayer {
    pub Body: Value,
    pub Remove: Vec<String>,
    pub Betas: Vec<BetaRequirement>,
}
impl ParameterLayer {
    pub fn Native(Body: Value) -> Result<Self> {
        Object(&Body)?;
        Ok(Self {
            Body,
            Remove: vec![],
            Betas: vec![],
        })
    }
}

#[derive(Debug)]
pub struct EffectiveParameters {
    pub Body: Value,
    pub Betas: BTreeSet<String>,
    /// Paths only: values can contain private provider configuration.
    pub OverwrittenPaths: BTreeSet<String>,
}

fn Object(Value: &Value) -> Result<&Map<String, Value>> {
    Value.as_object().ok_or_else(|| {
        Fault::New(
            "Model.ParameterObject",
            "Native parameters must be a JSON object",
        )
    })
}
fn PointerKey(Key: &str) -> String {
    Key.replace('~', "~0").replace('/', "~1")
}
fn Location(Name: &str, Rule: &Value) -> Result<Vec<String>> {
    match Rule.get("at") {
        None => Ok(vec![Name.into()]),
        Some(Value::String(Path)) if !Path.split('.').any(str::is_empty) => {
            Ok(Path.split('.').map(str::to_owned).collect())
        }
        _ => Err(Fault::New(
            "Model.ParameterCatalog",
            "Invalid native parameter path",
        )),
    }
}
fn Put(Target: &mut Value, Keys: &[String], Value: Value) -> Result<()> {
    let (Key, Rest) = Keys
        .split_first()
        .ok_or_else(|| Fault::New("Model.ParameterCatalog", "Empty native parameter path"))?;
    let Node = Target.as_object_mut().ok_or_else(|| {
        Fault::New(
            "Model.ParameterConflict",
            "Parameter path crosses a non-object",
        )
    })?;
    if Rest.is_empty() {
        Node.insert(Key.clone(), Value);
    } else {
        Put(
            Node.entry(Key.clone()).or_insert_with(|| json!({})),
            Rest,
            Value,
        )?;
    }
    Ok(())
}

fn CheckType(Name: &str, Value: &Value, Rule: &Value) -> Result<()> {
    let Valid = match Rule["kind"].as_str() {
        Some("number") => {
            Value.is_number()
                && (Rule["integer"] != true
                    || Value.as_f64().is_some_and(|Number| Number.fract() == 0.0))
        }
        Some("boolean") => Value.is_boolean(),
        Some("text" | "enum") => Value.is_string(),
        Some("list" | "set") => Value
            .as_array()
            .is_some_and(|Items| Items.iter().all(Value::is_string)),
        Some("ints") => Value.as_array().is_some_and(|Items| {
            Items
                .iter()
                .all(|Value| Value.as_f64().is_some_and(|Number| Number.fract() == 0.0))
        }),
        Some("bias") => Value
            .as_object()
            .is_some_and(|Object| Object.values().all(Value::is_number)),
        _ => {
            return Err(Fault::New(
                "Model.ParameterCatalog",
                "Unknown catalog rule kind",
            ));
        }
    };
    if !Valid {
        return Err(Fault::New(
            "Model.ParameterType",
            "Form parameter has the wrong JSON type",
        )
        .Param("Parameter", Name));
    }
    Ok(())
}
fn Advisory(Value: &Value, Rule: &Value) -> bool {
    if let Some(Number) = Value.as_f64()
        && (Rule["min"].as_f64().is_some_and(|Min| Number < Min)
            || Rule["max"].as_f64().is_some_and(|Max| Number > Max))
    {
        return true;
    }
    if let Some(Choices) = Rule["values"].as_array() {
        return Value.as_array().map_or_else(
            || !Choices.contains(Value),
            |Values| Values.iter().any(|Value| !Choices.contains(Value)),
        );
    }
    let Length = Value
        .as_str()
        .map(|Text| Text.chars().count())
        .or_else(|| Value.as_array().map(Vec::len));
    Length.is_some_and(|Count| Rule["max"].as_u64().is_some_and(|Max| Count as u64 > Max))
}

/// `api_catalog` is one API's catalog object, so extensions can supply their own.
pub fn Plan(ApiCatalog: &Value, Aliases: &Value, Native: &Value) -> Result<ParameterPlan> {
    let Rules = Object(&ApiCatalog["Parameters"])?;
    let Aliases = Object(Aliases)?;
    Object(Native)?;
    let mut Result = ParameterPlan {
        Fields: json!({}),
        Native: Native.clone(),
        AdapterParameters: Map::new(),
        AdvisoryParameters: BTreeSet::new(),
        Betas: vec![],
    };
    for (Name, Value) in Aliases {
        if let Some(Rule) = Rules.get(Name) {
            CheckType(Name, Value, Rule)?;
            if Advisory(Value, Rule) {
                Result.AdvisoryParameters.insert(Name.clone());
            }
            if let Some(Extra) = Rule.get("also") {
                for (Path, Value) in Object(Extra)? {
                    let Keys = Location(Path, &json!({"at":Path}))?;
                    Put(&mut Result.Fields, &Keys, Value.clone())?;
                }
            }
        }
    }
    for (Name, Value) in Aliases {
        let Some(Rule) = Rules.get(Name) else {
            Result.Fields[Name] = Value.clone();
            Result.AdvisoryParameters.insert(Name.clone());
            continue;
        };
        if Rule.get("at") == Some(&Value::Bool(false)) {
            Result.AdapterParameters.insert(Name.clone(), Value.clone());
            continue;
        }
        let Key = Value
            .as_str()
            .map(str::to_owned)
            // A non-string alias value selects its map entry by its JSON spelling.
            .unwrap_or_else(|| Value.to_string());
        let Wire = Rule
            .get("map")
            .and_then(|Map| Map.get(&Key))
            // A value without a catalog mapping is sent as written.
            .unwrap_or(Value);
        let Keys = Location(Name, Rule)?;
        Put(&mut Result.Fields, &Keys, Wire.clone())?;
        let Beta = Rule.get("beta").and_then(|Beta| {
            Beta.as_str()
                .or_else(|| Beta.get(&Key).and_then(Value::as_str))
        });
        if let Some(Beta) = Beta {
            Result.Betas.push(BetaRequirement {
                Name: Beta.into(),
                Value: Wire.clone(),
                Pointer: format!(
                    "/{}",
                    Keys.iter()
                        .map(|Key| PointerKey(Key))
                        .collect::<Vec<_>>()
                        .join("/")
                ),
            });
        }
    }
    Ok(Result)
}

impl ParameterPlan {
    /// Provider assemblers return the exact consumed keys and their native body.
    /// A transport must never send only `fields` while ignoring pending settings.
    pub fn Finish(
        self,
        Consumed: &BTreeSet<String>,
        Assembled: Value,
        AssemblyBetas: Vec<BetaRequirement>,
    ) -> Result<ParameterLayer> {
        let Expected: BTreeSet<_> = self.AdapterParameters.keys().cloned().collect();
        if Expected != *Consumed {
            return Err(Fault::New(
                "Model.ParameterAssembly",
                "Provider-specific parameters require complete native assembly",
            ));
        }
        Object(&Assembled)?;
        let mut Body = self.Fields;
        Merge(&mut Body, &Assembled, "", &mut BTreeSet::new());
        Merge(&mut Body, &self.Native, "", &mut BTreeSet::new());
        let mut Betas = self.Betas;
        Betas.extend(AssemblyBetas);
        // Do not carry requirements for values already superseded in this layer.
        Betas.retain(|Beta| Body.pointer(&Beta.Pointer) == Some(&Beta.Value));
        Ok(ParameterLayer {
            Body,
            Remove: vec![],
            Betas,
        })
    }
}

fn Merge(Base: &mut Value, Extra: &Value, Path: &str, Changed: &mut BTreeSet<String>) {
    if let (Some(BaseObject), Some(ExtraObject)) = (Base.as_object_mut(), Extra.as_object()) {
        for (Key, Value) in ExtraObject {
            let Child = format!("{Path}/{}", PointerKey(Key));
            match BaseObject.get_mut(Key) {
                Some(Previous) => Merge(Previous, Value, &Child, Changed),
                None => {
                    BaseObject.insert(Key.clone(), Value.clone());
                }
            }
        }
    } else {
        if Base != Extra {
            Changed.insert(Path.to_owned());
        }
        *Base = Extra.clone();
    }
}

fn Remove(Body: &mut Value, Pointer: &str) -> Result<()> {
    let Fault = || {
        Fault::New(
            "Model.ParameterRemove",
            "Parameter removal requires an existing JSON Pointer",
        )
    };
    if !Pointer.starts_with('/') {
        return Err(Fault());
    }
    let mut Chars = Pointer.chars();
    while let Some(Character) = Chars.next() {
        if Character == '~' && !matches!(Chars.next(), Some('0' | '1')) {
            return Err(Fault());
        }
    }
    let (Parent, Key) = Pointer.rsplit_once('/').ok_or_else(Fault)?;
    let Key = Key.replace("~1", "/").replace("~0", "~");
    let Target = Body.pointer_mut(Parent).ok_or_else(Fault)?;
    match Target {
        Value::Object(Fields) => Fields.remove(&Key).map(|_| ()).ok_or_else(Fault),
        Value::Array(Items) => {
            let Index: usize = Key.parse().map_err(|_| Fault())?;
            if Index >= Items.len() || Index.to_string() != Key {
                return Err(Fault());
            }
            Items.remove(Index);
            Ok(())
        }
        _ => Err(Fault()),
    }
}

/// Ordered instance, Recipe and Run layers. Null is a value, never deletion.
pub fn Compose(Layers: &[ParameterLayer]) -> Result<EffectiveParameters> {
    let mut Result = EffectiveParameters {
        Body: json!({}),
        Betas: BTreeSet::new(),
        OverwrittenPaths: BTreeSet::new(),
    };
    let mut Requirements: Vec<&BetaRequirement> = vec![];
    for Layer in Layers {
        Object(&Layer.Body)?;
        for Path in &Layer.Remove {
            Remove(&mut Result.Body, Path)?;
            Result.OverwrittenPaths.insert(Path.clone());
        }
        Merge(
            &mut Result.Body,
            &Layer.Body,
            "",
            &mut Result.OverwrittenPaths,
        );
        // Drop overridden requirements now, even if a later layer reuses the value.
        Requirements.retain(|Requirement| {
            Result.Body.pointer(&Requirement.Pointer) == Some(&Requirement.Value)
        });
        Requirements.extend(
            Layer
                .Betas
                .iter()
                .filter(|Beta| Result.Body.pointer(&Beta.Pointer) == Some(&Beta.Value)),
        );
    }
    Result.Betas = Requirements
        .into_iter()
        .map(|Requirement| Requirement.Name.clone())
        .collect();
    Ok(Result)
}
