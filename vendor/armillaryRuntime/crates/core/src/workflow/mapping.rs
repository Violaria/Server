use super::*;
/// What a mapping object refers to; any other value is a literal structure.
pub(super) enum Source<'a> {
    Literal,
    Input(&'a str),
    Step(&'a str, &'a str),
}
pub(super) fn reference(value: &Value) -> Result<Option<Source<'_>>> {
    let Some(map) = value.as_object() else {
        return Ok(None);
    };
    if map.contains_key("$literal") {
        if map.len() != 1 {
            return Err(Fault::new(
                "workflow.mapping",
                "$literal cannot have siblings",
            ));
        }
        return Ok(Some(Source::Literal));
    }
    if let Some(input) = map.get("$input") {
        if map.len() != 1 {
            return Err(Fault::new(
                "workflow.mapping",
                "$input cannot have siblings",
            ));
        }
        return Ok(Some(Source::Input(pointer(input)?)));
    }
    if let Some(step) = map.get("$step") {
        if map.len() != 2 || step.as_str().is_none_or(str::is_empty) {
            return Err(Fault::new(
                "workflow.mapping",
                "$step requires a node ID and pointer",
            ));
        }
        return Ok(Some(Source::Step(
            step.as_str().expect("checked"),
            pointer(
                map.get("pointer")
                    .ok_or_else(|| Fault::new("workflow.mapping", "Missing pointer"))?,
            )?,
        )));
    }
    Ok(None)
}
fn pointer(value: &Value) -> Result<&str> {
    let path = value
        .as_str()
        .ok_or_else(|| Fault::new("workflow.pointer", "Pointer must be a string"))?;
    if path.len() > 1024 || (!path.is_empty() && !path.starts_with('/')) {
        return Err(Fault::new("workflow.pointer", "Invalid JSON Pointer"));
    }
    let mut chars = path.chars();
    while let Some(character) = chars.next() {
        if character == '~' && !matches!(chars.next(), Some('0' | '1')) {
            return Err(Fault::new("workflow.pointer", "Invalid pointer escape"));
        }
    }
    Ok(path)
}
/// Add one location segment while unwinding a failed walk. Successful mappings
/// do not allocate diagnostic pointers.
pub(super) fn at(error: Fault, segment: &str) -> Fault {
    let segment = segment.replace('~', "~0").replace('/', "~1");
    let mut path = format!("/{segment}");
    if let Some(child) = error.params["path"].as_str() {
        path.push_str(child);
    }
    error.param("path", path)
}

pub fn dependencies(value: &Value) -> Result<BTreeSet<String>> {
    fn walk(value: &Value, depth: usize, deps: &mut BTreeSet<String>) -> Result<()> {
        if depth > LIMIT_WORKFLOW_MAPPING_DEPTH as usize {
            return Err(depthExceeded());
        }
        if let Some(source) = reference(value)? {
            if let Source::Step(id, _) = source {
                deps.insert(id.into());
            }
            return Ok(());
        }
        match value {
            Value::Object(object) => {
                for (key, child) in object {
                    walk(child, depth + 1, deps).map_err(|error| at(error, key))?;
                }
            }
            Value::Array(items) => {
                for (index, child) in items.iter().enumerate() {
                    walk(child, depth + 1, deps).map_err(|error| at(error, &index.to_string()))?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    bounded(value)?;
    let mut deps = BTreeSet::new();
    walk(value, 0, &mut deps)?;
    Ok(deps)
}
pub fn evaluate(value: &Value, input: &Value, outputs: &BTreeMap<String, Value>) -> Result<Value> {
    fn charge(used: &mut usize, cost: usize) -> Result<()> {
        *used = used.saturating_add(cost);
        if *used > VALUE_LIMIT {
            return Err(Fault::new(
                "workflow.valueLimit",
                format!(
                    "Expanded mapping exceeds {}",
                    crate::limits::byteSize(VALUE_LIMIT)
                ),
            ));
        }
        Ok(())
    }
    fn walk(
        value: &Value,
        input: &Value,
        outputs: &BTreeMap<String, Value>,
        depth: usize,
        used: &mut usize,
    ) -> Result<Value> {
        if depth > LIMIT_WORKFLOW_MAPPING_DEPTH as usize {
            return Err(depthExceeded());
        }
        if let Some(source) = reference(value)? {
            let (source, path) = match source {
                Source::Literal => (&value["$literal"], ""),
                Source::Input(path) => (input, path),
                Source::Step(id, path) => (
                    outputs.get(id).ok_or_else(|| {
                        Fault::new("workflow.reference", "Step output is not committed")
                    })?,
                    path,
                ),
            };
            let selected = source
                .pointer(path)
                .ok_or_else(|| Fault::new("workflow.pointer", "Pointer target does not exist"))?;
            charge(
                used,
                crate::stableJson::toVec(selected).expect("JSON").len(),
            )?;
            return Ok(selected.clone());
        }
        match value {
            Value::Array(array) => {
                charge(used, 2 + array.len())?;
                array
                    .iter()
                    .map(|child| walk(child, input, outputs, depth + 1, used))
                    .collect::<Result<Vec<_>>>()
                    .map(Value::Array)
            }
            Value::Object(object) => {
                charge(used, 2)?;
                object
                    .iter()
                    .map(|(key, value)| {
                        charge(used, crate::stableJson::toVec(key).expect("JSON").len() + 2)?;
                        Ok((key.clone(), walk(value, input, outputs, depth + 1, used)?))
                    })
                    .collect::<Result<serde_json::Map<_, _>>>()
                    .map(Value::Object)
            }
            _ => {
                charge(used, crate::stableJson::toVec(value).expect("JSON").len())?;
                Ok(value.clone())
            }
        }
    }
    bounded(input)?;
    let value = walk(value, input, outputs, 0, &mut 0)?;
    bounded(&value)?;
    Ok(value)
}
fn depthExceeded() -> Fault {
    Fault::new(
        "workflow.depth",
        format!("Mapping exceeds depth {LIMIT_WORKFLOW_MAPPING_DEPTH}"),
    )
}
