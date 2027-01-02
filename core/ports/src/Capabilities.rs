//! Capability execution is independent of models, frameworks and transport.
use crate::*;

pub struct CapabilityOutput {
    pub Data: Value,
    pub Summary: Value,
    pub Usage: Value,
    pub Artifacts: Vec<ArtifactRef>,
}

/// Preserves provider-reported usage before fetching an expiring media object.
#[async_trait]
pub trait CapabilityUsageSink: Send + Sync {
    async fn Observe(&self, Usage: &GatewayUsage) -> Result<()>;
}

/// Provider-created media tasks. Only submit may start a billable operation.
#[async_trait]
pub trait RemoteCapabilityDriver: Send + Sync {
    async fn Submit(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        Input: &Value,
    ) -> Result<String>;
    async fn Retrieve(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
        RemoteId: &str,
        Usage: &dyn CapabilityUsageSink,
    ) -> Result<CapabilityOutput>;
    async fn Cancel(&self, Binding: &ResolvedCapability, RemoteId: &str) -> Result<()>;
    /// Remove provider storage only after the gateway has committed the result.
    async fn Completed(&self, _Binding: &ResolvedCapability, _RemoteId: &str) {}
}

/// Ownership of a connection exposed by a capability driver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapabilityService {
    SpecializedInference,
    KnowledgeSource,
    MailAccount,
}

#[async_trait]
pub trait CapabilityDriver: Send + Sync {
    fn Service(&self) -> CapabilityService;
    fn Manifest(&self) -> DriverManifest;
    fn ImplementationDigest(&self) -> String;
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()>;
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value>;
    fn Validate(&self, Binding: &ResolvedCapability) -> Result<()>;
    /// Pure native request validation. Existing extensions opt into governed
    /// dispatch explicitly instead of silently skipping request admission.
    fn Preflight(&self, _Binding: &ResolvedCapability, _Input: &Value) -> Result<String> {
        Err(Fault::New(
            "Capability.PreflightUnsupported",
            "Driver has not implemented native request preflight",
        ))
    }
    /// Resolves scoped input references before accepting a native call.
    async fn ValidateSessionInput(
        &self,
        _Context: Option<&SessionContext>,
        _Input: &Value,
    ) -> Result<()> {
        Ok(())
    }
    /// How often a live session of this driver is given a picture while it
    /// watches a screen. None when it takes no pictures.
    fn WatchInterval(&self) -> Option<std::time::Duration> {
        None
    }
    /// Adapter-owned normalization; unknown provider fields remain raw evidence.
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        Gateway::Accounting::OpaqueUsage(Usage)
    }
    /// Conservative bounds for this native request; absence is never zero.
    fn QuotaBounds(
        &self,
        _Binding: &ResolvedCapability,
        _Input: &Value,
    ) -> Result<Vec<Gateway::Ledger::QuotaBound>> {
        Ok(vec![])
    }
    /// The largest token and request use of this native request, for cost quotas;
    /// absence refuses a call on an instance with a cost quota.
    fn CostBound(
        &self,
        _Binding: &ResolvedCapability,
        _Input: &Value,
    ) -> Result<Option<Gateway::Ledger::CostBound>> {
        Ok(None)
    }
    fn ProbeQuotaBounds(
        &self,
        _Instance: &BackendInstance,
    ) -> Result<Vec<Gateway::Ledger::QuotaBound>> {
        Ok(vec![])
    }
    fn ProbeUsage(&self, _Instance: &BackendInstance) -> GatewayUsage {
        GatewayUsage {
            ReportedTier: None,
            Quantities: vec![],
            Raw: None,
        }
    }
    fn Remote(&self) -> Option<&dyn RemoteCapabilityDriver> {
        None
    }
    fn JobOnly(&self) -> bool {
        false
    }
    fn SupportsService(&self) -> bool {
        false
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Binding: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput>;
    /// Host-owned maintenance uses the same driver without manufacturing a
    /// Session. Extensions opt in explicitly; session-only drivers remain valid.
    async fn InvokeService(
        &self,
        _Cancel: &CancellationToken,
        _Binding: &ResolvedCapability,
        _WorkId: &str,
        _Input: &Value,
    ) -> Result<CapabilityOutput> {
        Err(Fault::New(
            "Capability.ServiceUnsupported",
            "Driver does not support Host-owned capability work",
        ))
    }
}

/// A tool schema that selects an entry by `tag` and takes the entry's input as
/// `payload`. Each distinct input schema appears once, as a branch of
/// `payload` that names the entries using it; the root stays a plain object,
/// as providers require. The schema does not tie a payload to its tag: the
/// caller checks the payload against the selected entry's own schema.
pub fn TaggedInputSchema(Tag: &str, Payload: &str, Entries: &BTreeMap<String, Value>) -> Value {
    let mut Groups: Vec<(&Value, Vec<&str>)> = Vec::new();
    for (Name, Schema) in Entries {
        match Groups.iter_mut().find(|(Known, _)| *Known == Schema) {
            Some((_, Names)) => Names.push(Name),
            None => Groups.push((Schema, vec![Name])),
        }
    }
    let Input = match Groups.as_slice() {
        [(Schema, _)] => (*Schema).clone(),
        _ => json!({"anyOf":Groups
            .iter()
            .map(|(Schema, Names)| Described(Schema, &format!("For {Tag} {}.", Names.join(", "))))
            .collect::<Vec<_>>()}),
    };
    json!({"type":"object","properties":{Tag:{"type":"string","enum":Entries.keys().collect::<Vec<_>>()},Payload:Input},"required":[Tag,Payload],"additionalProperties":false})
}

/// `schema` with `label` before its own description.
fn Described(Schema: &Value, Label: &str) -> Value {
    match Schema {
        Value::Object(Object) => {
            let mut Object = Object.clone();
            let Text = match Object.get("description").and_then(Value::as_str) {
                Some(Own) => format!("{Label} {Own}"),
                None => Label.to_owned(),
            };
            Object.insert("description".into(), json!(Text));
            Value::Object(Object)
        }
        Other => json!({"allOf":[Other],"description":Label}),
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn EachDistinctSchemaIsOneBranchNamingItsEntries() {
        let Image = json!({"type":"object","properties":{"Prompt":{"type":"string"}},"required":["Prompt"],"additionalProperties":false,"description":"An image request."});
        let Speech = json!({"type":"object","properties":{"Text":{"type":"string"}},"required":["Text"],"additionalProperties":false});
        let Entries = BTreeMap::from([
            ("draw".to_owned(), Image.clone()),
            ("drawGemini".to_owned(), Image.clone()),
            ("speak".to_owned(), Speech.clone()),
        ]);
        let Schema = TaggedInputSchema("Binding", "Input", &Entries);
        for Key in ["oneOf", "anyOf", "allOf"] {
            assert!(Schema.get(Key).is_none());
        }
        let Branches = Schema["properties"]["Input"]["anyOf"].as_array().unwrap();
        assert_eq!(Branches.len(), 2);
        assert_eq!(
            Branches[0]["description"],
            "For Binding draw, drawGemini. An image request."
        );
        assert_eq!(Branches[1]["description"], "For Binding speak.");
        assert_eq!(
            serde_json::to_string(&Schema)
                .unwrap()
                .matches("\"Prompt\"")
                .count(),
            2,
            "the property and its required entry, once"
        );
        let Validator = jsonschema::validator_for(&Schema).unwrap();
        assert!(Validator.is_valid(&json!({"Binding":"draw","Input":{"Prompt":"a"}})));
        assert!(Validator.is_valid(&json!({"Binding":"speak","Input":{"Prompt":"a"}})));
        assert!(!Validator.is_valid(&json!({"Binding":"sing","Input":{"Text":"a"}})));
        assert!(!Validator.is_valid(&json!({"Binding":"draw","Input":{"other":1}})));
        let Single = BTreeMap::from([("speak".to_owned(), Speech.clone())]);
        assert_eq!(
            TaggedInputSchema("Binding", "Input", &Single)["properties"]["Input"],
            Speech
        );
    }
}
