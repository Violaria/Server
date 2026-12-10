use super::*;

pub fn protocolSchema(name: &str) -> Value {
    let document: Value =
        serde_json::from_str(ArmillaryProtocol::ProtocolSchema).expect("Bundled protocol schema");
    fn references(value: &Value, found: &mut BTreeSet<String>) {
        match value {
            Value::Object(fields) => {
                if let Some(reference) = fields
                    .get("$ref")
                    .and_then(Value::as_str)
                    .and_then(|value| value.strip_prefix("#/$defs/"))
                {
                    found.insert(reference.to_owned());
                }
                for value in fields.values() {
                    references(value, found);
                }
            }
            Value::Array(values) => {
                for value in values {
                    references(value, found);
                }
            }
            _ => {}
        }
    }
    let mut pending = BTreeSet::from([name.to_owned()]);
    let mut definitions = serde_json::Map::new();
    while let Some(name) = pending.pop_first() {
        if definitions.contains_key(&name) {
            continue;
        }
        let value = document["$defs"][&name].clone();
        references(&value, &mut pending);
        definitions.insert(name, value);
    }
    json!({"$defs":definitions,"$ref":format!("#/$defs/{name}")})
}
pub(super) fn builtins() -> Vec<Arc<dyn NodeExecutor>> {
    vec![
        Arc::new(ValidateResult),
        Arc::new(Transform),
        Arc::new(MergeState),
    ]
}

struct MergeState;

#[async_trait]
impl NodeExecutor for MergeState {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "mergeState".into(),
            implementationDigest: digest(b"armillaryMergeState"),
            configSchema: json!({"type":"object","properties":{"outputSchema":{"type":"object"}},"additionalProperties":false}),
            inputSchema: json!({
                "type":"object",
                "properties":{
                    "base":{"type":"object"},
                    "patches":{"type":"array","minItems":1,"maxItems":LimitWorkflowExpandedNodes,"items":{"type":"object"}}
                },
                "required":["patches"],"additionalProperties":false
            }),
            outputSchema: json!({"type":"object"}),
            sideEffect: SideEffect::None,
        }
    }

    fn resolve(&self, config: &Value) -> Result<WorkflowResolvedNode> {
        let mut contract = defaultContract(&self.specification());
        if let Some(output) = config.get("outputSchema") {
            if output["type"] != "object" {
                return Err(Fault::new(
                    "workflow.portType",
                    "State merges return objects",
                ));
            }
            contract.outputSchema = output.clone();
        }
        contract.retrySafety = WorkflowRetrySafety::ReadOnly;
        Ok(contract)
    }

    async fn execute(
        &self,
        _context: &NodeContext,
        _config: &Value,
        input: &Value,
    ) -> Result<Value> {
        let patches = input["patches"]
            .as_array()
            .ok_or_else(|| Fault::new("workflow.input", "State merge requires object patches"))?;
        let mut changes = serde_json::Map::new();
        for patch in patches {
            let entries = patch
                .as_object()
                .ok_or_else(|| Fault::new("workflow.input", "State patch must be an object"))?;
            for (key, value) in entries {
                if let Some(previous) = changes.insert(key.clone(), value.clone())
                    && &previous != value
                {
                    return Err(Fault::new(
                        "workflow.stateConflict",
                        "Parallel branches wrote different values",
                    )
                    .param("field", key.clone()));
                }
            }
        }
        let mut output = input
            .get("base")
            .and_then(Value::as_object)
            .map_or_else(serde_json::Map::new, Clone::clone);
        output.extend(changes);
        let output = Value::Object(output);
        bounded(&output)?;
        Ok(output)
    }
}
struct ValidateResult;
#[async_trait]
impl NodeExecutor for ValidateResult {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "validateResult".into(),
            implementationDigest: digest(b"armillaryValidateResult"),
            configSchema: protocolSchema("WorkflowValidateResultConfig"),
            inputSchema: protocolSchema("WorkflowResultInput"),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    fn resolve(&self, config: &Value) -> Result<WorkflowResolvedNode> {
        let mut resolved = defaultContract(&self.specification());
        resolved.outputSchema = config
            .get("schema")
            .cloned()
            .ok_or_else(|| Fault::new("workflow.schema", "Result schema is required"))?;
        schema(&resolved.outputSchema)?;
        Ok(resolved)
    }
    async fn execute(
        &self,
        _context: &NodeContext,
        _config: &Value,
        input: &Value,
    ) -> Result<Value> {
        match input["kind"].as_str() {
            Some("jsonText") => StrictJson::parse(
                input["text"]
                    .as_str()
                    .ok_or_else(|| Fault::new("workflow.resultJson", "JSON text is required"))?,
            ),
            Some("value") => input
                .get("value")
                .cloned()
                .ok_or_else(|| Fault::new("workflow.resultJson", "JSON value is required")),
            _ => Err(Fault::new(
                "workflow.resultJson",
                "Result input requires a known kind",
            )),
        }
    }
}
struct Transform;
#[async_trait]
impl NodeExecutor for Transform {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "transform".into(),
            implementationDigest: digest(b"armillaryTransform"),
            configSchema: protocolSchema("WorkflowTransformConfig"),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    fn resolve(&self, config: &Value) -> Result<WorkflowResolvedNode> {
        Expressions::validate(&config["expression"])?;
        let mut resolved = defaultContract(&self.specification());
        resolved.inputSchema = config["inputSchema"].clone();
        resolved.outputSchema = config["outputSchema"].clone();
        schema(&resolved.inputSchema)?;
        schema(&resolved.outputSchema)?;
        let inferred = Expressions::inferred(&config["expression"], &resolved.inputSchema)?;
        if !Contracts::compatible(&inferred, &resolved.outputSchema) {
            return Err(Fault::new(
                "workflow.portType",
                "Transform expression cannot satisfy its output schema",
            ));
        }
        Ok(resolved)
    }
    async fn execute(
        &self,
        _context: &NodeContext,
        config: &Value,
        input: &Value,
    ) -> Result<Value> {
        Expressions::evaluate(&config["expression"], input)
    }
}
