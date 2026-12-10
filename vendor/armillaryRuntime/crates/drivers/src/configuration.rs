//! Adapter metadata for editing configuration. Provider-specific numeric limits
//! remain the responsibility of the selected inference service.
use armillaryCore::{Fault, Result};
use serde_json::{Value, json};
/// Reads an integer instance parameter the instance may leave out. A value of
/// any other type is not what instance validation admits.
pub(crate) fn integerParameter(parameters: &Value, name: &str) -> Result<Option<u64>> {
    parameters
        .get(name)
        .map(|value| {
            value.as_u64().ok_or_else(|| {
                Fault::new(
                    "instance.parameters",
                    "Instance parameter is not an integer",
                )
                .param("parameter", name)
            })
        })
        .transpose()
}
pub fn instanceParameters(allowed: &[&str]) -> Value {
    let properties = allowed
        .iter()
        .map(|name| {
            (
                (*name).into(),
                match *name {
                    // The owning driver states which meters it implements.
                    "contextMeter" => json!({"type":"string"}),
                    "idleTimeoutSeconds" => json!({"type":"integer","minimum":1,"maximum":crate::limits::IDLE_TIMEOUT_SECONDS}),
                    "keepAliveSeconds" => json!({"type":"integer","minimum":0,"maximum":crate::limits::KEEP_ALIVE_SECONDS}),
                    "numGpu" => json!({"type":"integer","minimum":0,"maximum":crate::limits::GPU_COUNT}),
                    _ => json!({}),
                },
            )
        })
        .collect::<serde_json::Map<_, _>>();
    json!({"type":"object","properties":properties,"additionalProperties":false})
}
