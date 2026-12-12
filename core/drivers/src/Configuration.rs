//! Adapter metadata for editing configuration. Provider-specific numeric limits
//! remain the responsibility of the selected inference service.
use ArmillaryServerPorts::{Fault, Result};
use serde_json::{Value, json};
/// Reads an integer instance parameter the instance may leave out. A value of
/// any other type is not what instance validation admits.
pub(crate) fn IntegerParameter(Parameters: &Value, Name: &str) -> Result<Option<u64>> {
    Parameters
        .get(Name)
        .map(|Value| {
            Value.as_u64().ok_or_else(|| {
                Fault::New(
                    "Instance.Parameters",
                    "Instance parameter is not an integer",
                )
                .Param("Parameter", Name)
            })
        })
        .transpose()
}
pub fn InstanceParameters(Allowed: &[&str]) -> Value {
    let Properties = Allowed
        .iter()
        .map(|Name| {
            (
                (*Name).into(),
                match *Name {
                    // The owning driver states which meters it implements.
                    "ContextMeter" => json!({"type":"string"}),
                    "IdleTimeoutSeconds" => json!({"type":"integer","minimum":1,"maximum":crate::Limits::IdleTimeoutSeconds}),
                    "KeepAliveSeconds" => json!({"type":"integer","minimum":0,"maximum":crate::Limits::KeepAliveSeconds}),
                    "NumGpu" => json!({"type":"integer","minimum":0,"maximum":crate::Limits::GpuCount}),
                    _ => json!({}),
                },
            )
        })
        .collect::<serde_json::Map<_, _>>();
    json!({"type":"object","properties":Properties,"additionalProperties":false})
}
