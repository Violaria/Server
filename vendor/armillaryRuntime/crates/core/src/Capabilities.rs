//! Capability execution is independent of models, frameworks and transport.
use crate::*;

pub struct CapabilityOutput {
    pub data: Value,
    pub summary: Value,
    pub usage: Value,
    pub artifacts: Vec<ArtifactRef>,
}

/// Preserves provider-reported usage before fetching an expiring media object.
#[async_trait]
pub trait CapabilityUsageSink: Send + Sync {
    async fn observe(&self, usage: &GatewayUsage) -> Result<()>;
}

/// Provider-created media tasks. Only submit may start a billable operation.
#[async_trait]
pub trait RemoteCapabilityDriver: Send + Sync {
    async fn submit(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        input: &Value,
    ) -> Result<String>;
    async fn retrieve(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
        remoteId: &str,
        usage: &dyn CapabilityUsageSink,
    ) -> Result<CapabilityOutput>;
    async fn cancel(&self, binding: &ResolvedCapability, remoteId: &str) -> Result<()>;
}

#[async_trait]
pub trait CapabilityDriver: Send + Sync {
    fn manifest(&self) -> DriverManifest;
    fn implementationDigest(&self) -> String;
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()>;
    async fn probe(&self, instance: &BackendInstance) -> Result<Value>;
    fn validate(&self, binding: &ResolvedCapability) -> Result<()>;
    /// Pure native request validation. Existing extensions opt into governed
    /// dispatch explicitly instead of silently skipping request admission.
    fn preflight(&self, _binding: &ResolvedCapability, _input: &Value) -> Result<String> {
        Err(Fault::new(
            "capability.preflightUnsupported",
            "Driver has not implemented native request preflight",
        ))
    }
    /// Resolves scoped input references before accepting a native call.
    async fn validateSessionInput(
        &self,
        _context: Option<&SessionContext>,
        _input: &Value,
    ) -> Result<()> {
        Ok(())
    }
    /// Adapter-owned normalization; unknown provider fields remain raw evidence.
    fn nativeUsage(&self, usage: &Value) -> GatewayUsage {
        Gateway::Accounting::opaqueUsage(usage)
    }
    /// Conservative bounds for this native request; absence is never zero.
    fn quotaBounds(
        &self,
        _binding: &ResolvedCapability,
        _input: &Value,
    ) -> Result<Vec<Gateway::Ledger::QuotaBound>> {
        Ok(vec![])
    }
    /// The largest token and request use of this native request, for cost quotas;
    /// absence refuses a call on an instance with a cost quota.
    fn costBound(
        &self,
        _binding: &ResolvedCapability,
        _input: &Value,
    ) -> Result<Option<Gateway::Ledger::CostBound>> {
        Ok(None)
    }
    fn probeQuotaBounds(
        &self,
        _instance: &BackendInstance,
    ) -> Result<Vec<Gateway::Ledger::QuotaBound>> {
        Ok(vec![])
    }
    fn probeUsage(&self, _instance: &BackendInstance) -> GatewayUsage {
        GatewayUsage {
            quantities: vec![],
            raw: None,
        }
    }
    fn remote(&self) -> Option<&dyn RemoteCapabilityDriver> {
        None
    }
    fn jobOnly(&self) -> bool {
        false
    }
    fn supportsService(&self) -> bool {
        false
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        binding: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput>;
    /// Host-owned maintenance uses the same driver without manufacturing a
    /// Session. Extensions opt in explicitly; session-only drivers remain valid.
    async fn invokeService(
        &self,
        _cancel: &CancellationToken,
        _binding: &ResolvedCapability,
        _workId: &str,
        _input: &Value,
    ) -> Result<CapabilityOutput> {
        Err(Fault::new(
            "capability.serviceUnsupported",
            "Driver does not support Host-owned capability work",
        ))
    }
}

/// Expose concrete root properties for tool parsers while validating each pair.
pub fn taggedInputSchema(tag: &str, payload: &str, entries: &BTreeMap<String, Value>) -> Value {
    let schemas: Vec<_> = entries.values().cloned().collect();
    let input = if schemas.len() == 1 {
        schemas[0].clone()
    } else {
        let mut union = json!({"anyOf":schemas});
        if !schemas.is_empty() && schemas.iter().all(|schema| schema["type"] == "object") {
            let mut properties = serde_json::Map::new();
            for schema in &schemas {
                if let Some(fields) = schema["properties"].as_object() {
                    for (name, value) in fields {
                        properties
                            .entry(name.clone())
                            .or_insert_with(|| value.clone());
                    }
                }
            }
            union["type"] = json!("object");
            union["properties"] = json!(properties);
        }
        union
    };
    json!({"type":"object","properties":{tag:{"type":"string","enum":entries.keys().collect::<Vec<_>>()},payload:input},"required":[tag,payload],"additionalProperties":false,"oneOf":entries.iter().map(|(name,schema)|json!({"type":"object","properties":{tag:{"const":name},payload:schema},"required":[tag,payload],"additionalProperties":false})).collect::<Vec<_>>()})
}

/// A tagged union whose display properties admit every branch: a property the
/// branches type differently is shown as the alternatives, never as the first.
pub fn unionTaggedInputSchema(
    tag: &str,
    payload: &str,
    entries: &BTreeMap<String, Value>,
) -> Value {
    let mut union = taggedInputSchema(tag, payload, entries);
    if let Some(properties) = union["properties"][payload]["properties"].as_object_mut()
        && entries.len() > 1
    {
        for (name, value) in properties {
            let alternatives: Vec<Value> = entries
                .values()
                .map(|schema| {
                    schema["properties"]
                        .get(name)
                        .cloned()
                        // A capability whose schema omits this property accepts any value for it.
                        .unwrap_or_else(|| json!({}))
                })
                .collect();
            if alternatives.iter().any(|alternative| alternative != value) {
                *value = json!({"anyOf": alternatives});
            }
        }
    }
    union
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn overlappingPayloadPropertiesAcceptEveryTaggedBranchAndPreserveOldPins() {
        let entries = BTreeMap::from([
            (
                "capability".into(),
                json!({"type":"object","properties":{"input":{"type":"object"},"binding":{"type":"string"}},"required":["input","binding"],"additionalProperties":false}),
            ),
            (
                "escapement".into(),
                json!({"type":"object","properties":{"input":{},"workflow":{"type":"string"}},"required":["input","workflow"],"additionalProperties":false}),
            ),
        ]);
        let new = unionTaggedInputSchema("kind", "input", &entries);
        let validator = jsonschema::validator_for(&new).unwrap();
        for input in [json!([1, 2]), json!(3), json!("text"), json!({"items":[]})] {
            assert!(validator.is_valid(
                &json!({"kind":"escapement","input":{"workflow":"batch","input":input}})
            ));
        }
        assert!(
            !validator.is_valid(&json!({"kind":"capability","input":{"binding":"x","input":[1]}}))
        );
        assert!(
            !validator.is_valid(&json!({"kind":"escapement","input":{"binding":"x","input":{}}}))
        );
        assert_ne!(new, taggedInputSchema("kind", "input", &entries));
    }
}
