//! Reject provably incompatible ports; values remain checked at execution boundaries.
use super::*;

pub(super) fn FieldSchema(Schema: &Value, Pointer: &str) -> Value {
    if Pointer.is_empty() {
        return Schema.clone();
    }
    let mut Current = Schema;
    // An admitted pointer is empty or starts with `/`; the empty one returned above.
    for Field in Pointer.strip_prefix('/').unwrap_or(Pointer).split('/') {
        let Field = Field.replace("~1", "/").replace("~0", "~");
        Current = if Current["type"] == "array" {
            &Current["items"]
        } else {
            &Current["properties"][&Field]
        };
        if Current.is_null() {
            return json!({});
        }
    }
    Current.clone()
}
pub(super) fn LiteralSchema(Value: &Value) -> Value {
    match Value {
        Value::Null => json!({"type":"null"}),
        Value::Bool(_) => json!({"type":"boolean"}),
        Value::Number(Number) => {
            json!({"type":if Number.is_i64() || Number.is_u64() {"integer"} else {"number"}})
        }
        Value::String(_) => json!({"type":"string"}),
        Value::Array(_) => json!({"type":"array"}),
        Value::Object(Fields) => {
            json!({"type":"object","properties":Fields.iter().map(|(Key,Value)|(Key.clone(),LiteralSchema(Value))).collect::<serde_json::Map<_,_>>()})
        }
    }
}
/// Schema of what a mapping produces. The mapping grammar has one reader,
/// `mapping::Reference`; a reference it rejects or a step that is not a node
/// of the definition is a fault here as well.
fn MappedSchema(Value: &Value, Input: &Value, Outputs: &BTreeMap<String, Value>) -> Result<Value> {
    match Mapping::Reference(Value)? {
        Some(Mapping::Source::Input(Pointer)) => return Ok(FieldSchema(Input, Pointer)),
        Some(Mapping::Source::Step(Step, Pointer)) => {
            let Output = Outputs
                .get(Step)
                .ok_or_else(|| Fault::New("Workflow.Reference", "Unknown node dependency"))?;
            return Ok(FieldSchema(Output, Pointer));
        }
        Some(Mapping::Source::Literal) => return Ok(LiteralSchema(&Value["$Literal"])),
        None => {}
    }
    let Some(Fields) = Value.as_object() else {
        return Ok(LiteralSchema(Value));
    };
    let Properties = Fields
        .iter()
        .map(|(Key, Value)| Ok((Key.clone(), MappedSchema(Value, Input, Outputs)?)))
        .collect::<Result<serde_json::Map<_, _>>>()?;
    Ok(json!({"type":"object","properties":Properties}))
}
pub(super) fn Compatible(Producer: &Value, Consumer: &Value) -> bool {
    let Actual = Producer["type"].as_str();
    let Accepted: Vec<&str> = match Consumer.get("type") {
        Some(Value::String(Kind)) => vec![Kind],
        Some(Value::Array(Kinds)) => Kinds.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    if let Some(Actual) = Actual
        && !Accepted.is_empty()
        && !Accepted.contains(&Actual)
        && !(Actual == "integer" && Accepted.contains(&"number"))
    {
        return false;
    }
    if let (Some(Fields), Some(Expected)) = (
        Producer["properties"].as_object(),
        Consumer["properties"].as_object(),
    ) {
        for (Key, Field) in Fields {
            if let Some(Expected) = Expected.get(Key)
                && !Compatible(Field, Expected)
            {
                return false;
            }
        }
    }
    true
}
pub(super) fn Validate(Registry: &Registry, Definition: &WorkflowDefinition) -> Result<()> {
    let Outputs = Definition
        .Nodes
        .iter()
        .map(|Node| Ok((Node.Id.clone(), Registry.Resolve(Node)?.OutputSchema)))
        .collect::<Result<BTreeMap<_, _>>>()?;
    for (Index, Node) in Definition.Nodes.iter().enumerate() {
        let Input = MappedSchema(&Node.Input, &Definition.InputSchema, &Outputs)?;
        let Target = Registry.Resolve(Node)?.InputSchema;
        if !Compatible(&Input, &Target) {
            return Err(Fault::New(
                "Workflow.PortType",
                "Mapped input cannot satisfy the receiving node type",
            )
            .Param("Node", Node.Id.clone())
            .Param("Path", format!("/Nodes/{Index}/Input")));
        }
        if let Some(Condition) = &Node.When
            && !Compatible(
                &MappedSchema(Condition, &Definition.InputSchema, &Outputs)?,
                &json!({"type":"boolean"}),
            )
        {
            return Err(
                Fault::New("Workflow.Condition", "Condition cannot produce a boolean")
                    .Param("Node", Node.Id.clone())
                    .Param("Path", format!("/Nodes/{Index}/When")),
            );
        }
    }
    if !Compatible(
        &MappedSchema(&Definition.Output, &Definition.InputSchema, &Outputs)?,
        &Definition.OutputSchema,
    ) {
        return Err(Fault::New(
            "Workflow.PortType",
            "Mapped workflow output has an incompatible type",
        )
        .Param("Path", "/Output"));
    }
    Ok(())
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn AMalformedOrDanglingStepReferenceIsAFault() {
        let Outputs = BTreeMap::from([("Known".to_owned(), json!({"type":"string"}))]);
        let Schema = |Mapping: Value| MappedSchema(&Mapping, &json!({}), &Outputs);
        assert_eq!(
            Schema(json!({"field":{"$Step":"Known","Pointer":""}})).unwrap(),
            json!({"type":"object","properties":{"field":{"type":"string"}}})
        );
        assert_eq!(
            Schema(json!({"$Step":"Known"})).unwrap_err().Code,
            "Workflow.Mapping"
        );
        assert_eq!(
            Schema(json!({"$Step":"Known","Pointer":7}))
                .unwrap_err()
                .Code,
            "Workflow.Pointer"
        );
        assert_eq!(
            Schema(json!({"$Step":"absent","Pointer":""}))
                .unwrap_err()
                .Code,
            "Workflow.Reference"
        );
    }
}
