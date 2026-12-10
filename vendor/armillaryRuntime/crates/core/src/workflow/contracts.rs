//! Reject provably incompatible ports; values remain checked at execution boundaries.
use super::*;

pub(super) fn fieldSchema(schema: &Value, pointer: &str) -> Value {
    if pointer.is_empty() {
        return schema.clone();
    }
    let mut current = schema;
    // An admitted pointer is empty or starts with `/`; the empty one returned above.
    for field in pointer.strip_prefix('/').unwrap_or(pointer).split('/') {
        let field = field.replace("~1", "/").replace("~0", "~");
        current = if current["type"] == "array" {
            &current["items"]
        } else {
            &current["properties"][&field]
        };
        if current.is_null() {
            return json!({});
        }
    }
    current.clone()
}
pub(super) fn literalSchema(value: &Value) -> Value {
    match value {
        Value::Null => json!({"type":"null"}),
        Value::Bool(_) => json!({"type":"boolean"}),
        Value::Number(number) => {
            json!({"type":if number.is_i64() || number.is_u64() {"integer"} else {"number"}})
        }
        Value::String(_) => json!({"type":"string"}),
        Value::Array(_) => json!({"type":"array"}),
        Value::Object(fields) => {
            json!({"type":"object","properties":fields.iter().map(|(key,value)|(key.clone(),literalSchema(value))).collect::<serde_json::Map<_,_>>()})
        }
    }
}
/// Schema of what a mapping produces. The mapping grammar has one reader,
/// `mapping::reference`; a reference it rejects or a step that is not a node
/// of the definition is a fault here as well.
fn mappedSchema(value: &Value, input: &Value, outputs: &BTreeMap<String, Value>) -> Result<Value> {
    match mapping::reference(value)? {
        Some(mapping::Source::Input(pointer)) => return Ok(fieldSchema(input, pointer)),
        Some(mapping::Source::Step(step, pointer)) => {
            let output = outputs
                .get(step)
                .ok_or_else(|| Fault::new("workflow.reference", "Unknown node dependency"))?;
            return Ok(fieldSchema(output, pointer));
        }
        Some(mapping::Source::Literal) => return Ok(literalSchema(&value["$literal"])),
        None => {}
    }
    let Some(fields) = value.as_object() else {
        return Ok(literalSchema(value));
    };
    let properties = fields
        .iter()
        .map(|(key, value)| Ok((key.clone(), mappedSchema(value, input, outputs)?)))
        .collect::<Result<serde_json::Map<_, _>>>()?;
    Ok(json!({"type":"object","properties":properties}))
}
pub(super) fn compatible(producer: &Value, consumer: &Value) -> bool {
    let actual = producer["type"].as_str();
    let accepted: Vec<&str> = match consumer.get("type") {
        Some(Value::String(kind)) => vec![kind],
        Some(Value::Array(kinds)) => kinds.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    if let Some(actual) = actual
        && !accepted.is_empty()
        && !accepted.contains(&actual)
        && !(actual == "integer" && accepted.contains(&"number"))
    {
        return false;
    }
    if let (Some(fields), Some(expected)) = (
        producer["properties"].as_object(),
        consumer["properties"].as_object(),
    ) {
        for (key, field) in fields {
            if let Some(expected) = expected.get(key)
                && !compatible(field, expected)
            {
                return false;
            }
        }
    }
    true
}
pub(super) fn validate(registry: &Registry, definition: &WorkflowDefinition) -> Result<()> {
    let outputs = definition
        .nodes
        .iter()
        .map(|node| Ok((node.id.clone(), registry.resolve(node)?.outputSchema)))
        .collect::<Result<BTreeMap<_, _>>>()?;
    for (index, node) in definition.nodes.iter().enumerate() {
        let input = mappedSchema(&node.input, &definition.inputSchema, &outputs)?;
        let target = registry.resolve(node)?.inputSchema;
        if !compatible(&input, &target) {
            return Err(Fault::new(
                "workflow.portType",
                "Mapped input cannot satisfy the receiving node type",
            )
            .param("node", node.id.clone())
            .param("path", format!("/nodes/{index}/input")));
        }
        if let Some(condition) = &node.when
            && !compatible(
                &mappedSchema(condition, &definition.inputSchema, &outputs)?,
                &json!({"type":"boolean"}),
            )
        {
            return Err(
                Fault::new("workflow.condition", "Condition cannot produce a boolean")
                    .param("node", node.id.clone())
                    .param("path", format!("/nodes/{index}/when")),
            );
        }
    }
    if !compatible(
        &mappedSchema(&definition.output, &definition.inputSchema, &outputs)?,
        &definition.outputSchema,
    ) {
        return Err(Fault::new(
            "workflow.portType",
            "Mapped workflow output has an incompatible type",
        )
        .param("path", "/output"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aMalformedOrDanglingStepReferenceIsAFault() {
        let outputs = BTreeMap::from([("known".to_owned(), json!({"type":"string"}))]);
        let schema = |mapping: Value| mappedSchema(&mapping, &json!({}), &outputs);
        assert_eq!(
            schema(json!({"field":{"$step":"known","pointer":""}})).unwrap(),
            json!({"type":"object","properties":{"field":{"type":"string"}}})
        );
        assert_eq!(
            schema(json!({"$step":"known"})).unwrap_err().code,
            "workflow.mapping"
        );
        assert_eq!(
            schema(json!({"$step":"known","pointer":7}))
                .unwrap_err()
                .code,
            "workflow.pointer"
        );
        assert_eq!(
            schema(json!({"$step":"absent","pointer":""}))
                .unwrap_err()
                .code,
            "workflow.reference"
        );
    }
}
