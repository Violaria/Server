use super::*;
/// What a mapping object refers to; any other value is a literal structure.
pub(super) enum Source<'a> {
    Literal,
    Input(&'a str),
    Step(&'a str, &'a str),
}
pub(super) fn Reference(Value: &Value) -> Result<Option<Source<'_>>> {
    let Some(Map) = Value.as_object() else {
        return Ok(None);
    };
    if Map.contains_key("$Literal") {
        if Map.len() != 1 {
            return Err(Fault::New(
                "Workflow.Mapping",
                "$Literal cannot have siblings",
            ));
        }
        return Ok(Some(Source::Literal));
    }
    if let Some(Input) = Map.get("$Input") {
        if Map.len() != 1 {
            return Err(Fault::New(
                "Workflow.Mapping",
                "$Input cannot have siblings",
            ));
        }
        return Ok(Some(Source::Input(Pointer(Input)?)));
    }
    if let Some(Step) = Map.get("$Step") {
        if Map.len() != 2 || Step.as_str().is_none_or(str::is_empty) {
            return Err(Fault::New(
                "Workflow.Mapping",
                "$Step requires a node ID and pointer",
            ));
        }
        return Ok(Some(Source::Step(
            Step.as_str().expect("checked"),
            Pointer(
                Map.get("Pointer")
                    .ok_or_else(|| Fault::New("Workflow.Mapping", "Missing pointer"))?,
            )?,
        )));
    }
    Ok(None)
}
fn Pointer(Value: &Value) -> Result<&str> {
    let Path = Value
        .as_str()
        .ok_or_else(|| Fault::New("Workflow.Pointer", "Pointer must be a string"))?;
    if Path.len() > 1024 || (!Path.is_empty() && !Path.starts_with('/')) {
        return Err(Fault::New("Workflow.Pointer", "Invalid JSON Pointer"));
    }
    let mut Chars = Path.chars();
    while let Some(Character) = Chars.next() {
        if Character == '~' && !matches!(Chars.next(), Some('0' | '1')) {
            return Err(Fault::New("Workflow.Pointer", "Invalid pointer escape"));
        }
    }
    Ok(Path)
}
/// Add one location segment while unwinding a failed walk. Successful mappings
/// do not allocate diagnostic pointers.
pub(super) fn At(Error: Fault, Segment: &str) -> Fault {
    let Segment = Segment.replace('~', "~0").replace('/', "~1");
    let mut Path = format!("/{Segment}");
    if let Some(Child) = Error.Params["Path"].as_str() {
        Path.push_str(Child);
    }
    Error.Param("Path", Path)
}

pub fn Dependencies(Value: &Value) -> Result<BTreeSet<String>> {
    fn Walk(Value: &Value, Depth: usize, Deps: &mut BTreeSet<String>) -> Result<()> {
        if Depth > LimitWorkflowMappingDepth as usize {
            return Err(DepthExceeded());
        }
        if let Some(Source) = Reference(Value)? {
            if let Source::Step(Id, _) = Source {
                Deps.insert(Id.into());
            }
            return Ok(());
        }
        match Value {
            Value::Object(Object) => {
                for (Key, Child) in Object {
                    Walk(Child, Depth + 1, Deps).map_err(|Error| At(Error, Key))?;
                }
            }
            Value::Array(Items) => {
                for (Index, Child) in Items.iter().enumerate() {
                    Walk(Child, Depth + 1, Deps).map_err(|Error| At(Error, &Index.to_string()))?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    Bounded(Value)?;
    let mut Deps = BTreeSet::new();
    Walk(Value, 0, &mut Deps)?;
    Ok(Deps)
}
pub fn Evaluate(Value: &Value, Input: &Value, Outputs: &BTreeMap<String, Value>) -> Result<Value> {
    fn Charge(Used: &mut usize, Cost: usize) -> Result<()> {
        *Used = Used.saturating_add(Cost);
        if *Used > ValueLimit {
            return Err(Fault::New(
                "Workflow.ValueLimit",
                format!(
                    "Expanded mapping exceeds {}",
                    crate::Limits::ByteSize(ValueLimit)
                ),
            ));
        }
        Ok(())
    }
    fn Walk(
        Value: &Value,
        Input: &Value,
        Outputs: &BTreeMap<String, Value>,
        Depth: usize,
        Used: &mut usize,
    ) -> Result<Value> {
        if Depth > LimitWorkflowMappingDepth as usize {
            return Err(DepthExceeded());
        }
        if let Some(Source) = Reference(Value)? {
            let (Source, Path) = match Source {
                Source::Literal => (&Value["$Literal"], ""),
                Source::Input(Path) => (Input, Path),
                Source::Step(Id, Path) => (
                    Outputs.get(Id).ok_or_else(|| {
                        Fault::New("Workflow.Reference", "Step output is not committed")
                    })?,
                    Path,
                ),
            };
            let Selected = Source
                .pointer(Path)
                .ok_or_else(|| Fault::New("Workflow.Pointer", "Pointer target does not exist"))?;
            Charge(
                Used,
                crate::StableJson::ToVec(Selected).expect("JSON").len(),
            )?;
            return Ok(Selected.clone());
        }
        match Value {
            Value::Array(Array) => {
                Charge(Used, 2 + Array.len())?;
                Array
                    .iter()
                    .map(|Child| Walk(Child, Input, Outputs, Depth + 1, Used))
                    .collect::<Result<Vec<_>>>()
                    .map(Value::Array)
            }
            Value::Object(Object) => {
                Charge(Used, 2)?;
                Object
                    .iter()
                    .map(|(Key, Value)| {
                        Charge(Used, crate::StableJson::ToVec(Key).expect("JSON").len() + 2)?;
                        Ok((Key.clone(), Walk(Value, Input, Outputs, Depth + 1, Used)?))
                    })
                    .collect::<Result<serde_json::Map<_, _>>>()
                    .map(Value::Object)
            }
            _ => {
                Charge(Used, crate::StableJson::ToVec(Value).expect("JSON").len())?;
                Ok(Value.clone())
            }
        }
    }
    Bounded(Input)?;
    let Value = Walk(Value, Input, Outputs, 0, &mut 0)?;
    Bounded(&Value)?;
    Ok(Value)
}
fn DepthExceeded() -> Fault {
    Fault::New(
        "Workflow.Depth",
        format!("Mapping exceeds depth {LimitWorkflowMappingDepth}"),
    )
}
