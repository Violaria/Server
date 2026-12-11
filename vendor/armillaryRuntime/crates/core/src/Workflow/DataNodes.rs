use super::*;

pub fn ProtocolSchema(Name: &str) -> Value {
    let Document: Value =
        serde_json::from_str(ArmillaryProtocol::ProtocolSchema).expect("Bundled protocol schema");
    fn References(Value: &Value, Found: &mut BTreeSet<String>) {
        match Value {
            Value::Object(Fields) => {
                if let Some(Reference) = Fields
                    .get("$ref")
                    .and_then(Value::as_str)
                    .and_then(|Value| Value.strip_prefix("#/$defs/"))
                {
                    Found.insert(Reference.to_owned());
                }
                for Value in Fields.values() {
                    References(Value, Found);
                }
            }
            Value::Array(Values) => {
                for Value in Values {
                    References(Value, Found);
                }
            }
            _ => {}
        }
    }
    let mut Pending = BTreeSet::from([Name.to_owned()]);
    let mut Definitions = serde_json::Map::new();
    while let Some(Name) = Pending.pop_first() {
        if Definitions.contains_key(&Name) {
            continue;
        }
        let Value = Document["$defs"][&Name].clone();
        References(&Value, &mut Pending);
        Definitions.insert(Name, Value);
    }
    json!({"$defs":Definitions,"$ref":format!("#/$defs/{Name}")})
}
pub(super) fn Builtins() -> Vec<Arc<dyn NodeExecutor>> {
    vec![
        Arc::new(ValidateResult),
        Arc::new(Transform),
        Arc::new(MergeState),
    ]
}

struct MergeState;

#[async_trait]
impl NodeExecutor for MergeState {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "MergeState".into(),
            ImplementationDigest: Digest(b"armillaryMergeState"),
            ConfigSchema: json!({"type":"object","properties":{"OutputSchema":{"type":"object"}},"additionalProperties":false}),
            InputSchema: json!({
                "type":"object",
                "properties":{
                    "Base":{"type":"object"},
                    "Patches":{"type":"array","minItems":1,"maxItems":LimitWorkflowExpandedNodes,"items":{"type":"object"}}
                },
                "required":["Patches"],"additionalProperties":false
            }),
            OutputSchema: json!({"type":"object"}),
            SideEffect: SideEffect::None,
        }
    }

    fn Resolve(&self, Config: &Value) -> Result<WorkflowResolvedNode> {
        let mut Contract = DefaultContract(&self.Specification());
        if let Some(Output) = Config.get("OutputSchema") {
            if Output["type"] != "object" {
                return Err(Fault::New(
                    "Workflow.PortType",
                    "State merges return objects",
                ));
            }
            Contract.OutputSchema = Output.clone();
        }
        Contract.RetrySafety = WorkflowRetrySafety::ReadOnly;
        Ok(Contract)
    }

    async fn Execute(
        &self,
        _Context: &NodeContext,
        _Config: &Value,
        Input: &Value,
    ) -> Result<Value> {
        let Patches = Input["Patches"]
            .as_array()
            .ok_or_else(|| Fault::New("Workflow.Input", "State merge requires object patches"))?;
        let mut Changes = serde_json::Map::new();
        for Patch in Patches {
            let Entries = Patch
                .as_object()
                .ok_or_else(|| Fault::New("Workflow.Input", "State patch must be an object"))?;
            for (Key, Value) in Entries {
                if let Some(Previous) = Changes.insert(Key.clone(), Value.clone())
                    && &Previous != Value
                {
                    return Err(Fault::New(
                        "Workflow.StateConflict",
                        "Parallel branches wrote different values",
                    )
                    .Param("Field", Key.clone()));
                }
            }
        }
        let mut Output = Input
            .get("Base")
            .and_then(Value::as_object)
            .map_or_else(serde_json::Map::new, Clone::clone);
        Output.extend(Changes);
        let Output = Value::Object(Output);
        Bounded(&Output)?;
        Ok(Output)
    }
}
struct ValidateResult;
#[async_trait]
impl NodeExecutor for ValidateResult {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "ValidateResult".into(),
            ImplementationDigest: Digest(b"armillaryValidateResult"),
            ConfigSchema: ProtocolSchema("WorkflowValidateResultConfig"),
            InputSchema: ProtocolSchema("WorkflowResultInput"),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    fn Resolve(&self, Config: &Value) -> Result<WorkflowResolvedNode> {
        let mut Resolved = DefaultContract(&self.Specification());
        Resolved.OutputSchema = Config
            .get("Schema")
            .cloned()
            .ok_or_else(|| Fault::New("Workflow.Schema", "Result schema is required"))?;
        Schema(&Resolved.OutputSchema)?;
        Ok(Resolved)
    }
    async fn Execute(
        &self,
        _Context: &NodeContext,
        _Config: &Value,
        Input: &Value,
    ) -> Result<Value> {
        match Input["Kind"].as_str() {
            Some("JsonText") => StrictJson::Parse(
                Input["Text"]
                    .as_str()
                    .ok_or_else(|| Fault::New("Workflow.ResultJson", "JSON text is required"))?,
            ),
            Some("Value") => Input
                .get("Value")
                .cloned()
                .ok_or_else(|| Fault::New("Workflow.ResultJson", "JSON value is required")),
            _ => Err(Fault::New(
                "Workflow.ResultJson",
                "Result input requires a known kind",
            )),
        }
    }
}
struct Transform;
#[async_trait]
impl NodeExecutor for Transform {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "Transform".into(),
            ImplementationDigest: Digest(b"armillaryTransform"),
            ConfigSchema: ProtocolSchema("WorkflowTransformConfig"),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    fn Resolve(&self, Config: &Value) -> Result<WorkflowResolvedNode> {
        Expressions::Validate(&Config["Expression"])?;
        let mut Resolved = DefaultContract(&self.Specification());
        Resolved.InputSchema = Config["InputSchema"].clone();
        Resolved.OutputSchema = Config["OutputSchema"].clone();
        Schema(&Resolved.InputSchema)?;
        Schema(&Resolved.OutputSchema)?;
        let Inferred = Expressions::Inferred(&Config["Expression"], &Resolved.InputSchema)?;
        if !Contracts::Compatible(&Inferred, &Resolved.OutputSchema) {
            return Err(Fault::New(
                "Workflow.PortType",
                "Transform expression cannot satisfy its output schema",
            ));
        }
        Ok(Resolved)
    }
    async fn Execute(
        &self,
        _Context: &NodeContext,
        Config: &Value,
        Input: &Value,
    ) -> Result<Value> {
        Expressions::Evaluate(&Config["Expression"], Input)
    }
}
