//! Bounded pure expressions. No implicit coercion or execution authority.
use super::*;

fn fault(message: &str) -> Fault {
    Fault::new("workflow.expression", message)
}
pub(super) fn validate(expression: &Value) -> Result<()> {
    bounded(expression)?;
    let mut count = 0;
    measure(expression, 0, &mut count)?;
    ArmillaryProtocol::ValidateDocument("WorkflowExpression", expression).map_err(|error| fault(&error))
}
fn measure(expression: &Value, depth: u64, count: &mut u64) -> Result<()> {
    *count += 1;
    if depth > LimitWorkflowExpressionDepth || *count > LimitWorkflowExpressionNodes {
        return Err(Fault::new(
            "workflow.expressionLimit",
            "Expression exceeds depth or node limit",
        ));
    }
    if expression["kind"] == "object"
        && expression["keys"].as_array().map(Vec::len)
            != expression["arguments"].as_array().map(Vec::len)
    {
        return Err(fault("Object keys and arguments must have equal lengths"));
    }
    if expression["kind"] == "input" {
        let pointer = expression["pointer"]
            .as_str()
            .ok_or_else(|| fault("Input pointer is missing"))?;
        let mut characters = pointer.chars();
        while let Some(character) = characters.next() {
            if character == '~' && !matches!(characters.next(), Some('0' | '1')) {
                return Err(fault("Invalid JSON Pointer escape"));
            }
        }
    }
    if let Some(arguments) = expression["arguments"].as_array() {
        for argument in arguments {
            measure(argument, depth + 1, count)?;
        }
    }
    Ok(())
}
pub(super) fn evaluate(expression: &Value, input: &Value) -> Result<Value> {
    let kind = expression["kind"]
        .as_str()
        .ok_or_else(|| fault("Expression kind is missing"))?;
    let value = match kind {
        "literal" => expression
            .get("value")
            .cloned()
            .ok_or_else(|| fault("Literal value is missing"))?,
        "input" => input
            .pointer(
                expression["pointer"]
                    .as_str()
                    .ok_or_else(|| fault("Input pointer is missing"))?,
            )
            .cloned()
            .ok_or_else(|| fault("Input pointer does not exist"))?,
        _ => operation(kind, expression, input)?,
    };
    bounded(&value)?;
    Ok(value)
}
fn boolean(value: &Value) -> Result<bool> {
    value
        .as_bool()
        .ok_or_else(|| fault("Boolean operand is required"))
}
pub(super) fn inferred(expression: &Value, inputSchema: &Value) -> Result<Value> {
    let kind = expression["kind"]
        .as_str()
        .ok_or_else(|| fault("Expression kind is missing"))?;
    match kind {
        "literal" => return Ok(Contracts::literalSchema(&expression["value"])),
        "input" => {
            return Ok(Contracts::fieldSchema(
                inputSchema,
                expression["pointer"]
                    .as_str()
                    .ok_or_else(|| fault("Input pointer is missing"))?,
            ));
        }
        _ => {}
    }
    let arguments = expression["arguments"]
        .as_array()
        .ok_or_else(|| fault("Arguments are required"))?
        .iter()
        .map(|argument| inferred(argument, inputSchema))
        .collect::<Result<Vec<_>>>()?;
    let expected = match kind {
        "not" | "and" | "or" => Some("boolean"),
        "template" => Some("string"),
        _ => None,
    };
    if let Some(expected) = expected
        && arguments
            .iter()
            .any(|schema| !Contracts::compatible(schema, &json!({"type":expected})))
    {
        return Err(fault(
            "Expression operand has an incompatible declared type",
        ));
    }
    Ok(match kind {
        "object" => {
            let keys = expression["keys"]
                .as_array()
                .ok_or_else(|| fault("Object keys are required"))?;
            let properties = keys
                .iter()
                .zip(arguments)
                .map(|(key, value)| {
                    Ok((
                        key.as_str()
                            .ok_or_else(|| fault("Object key must be text"))?
                            .to_owned(),
                        value,
                    ))
                })
                .collect::<Result<serde_json::Map<_, _>>>()?;
            json!({"type":"object","properties":properties})
        }
        "array" => json!({"type":"array"}),
        "equal" | "not" | "and" | "or" => json!({"type":"boolean"}),
        "template" | "json" => json!({"type":"string"}),
        _ => return Err(fault("Unknown expression operation")),
    })
}
fn operation(kind: &str, expression: &Value, input: &Value) -> Result<Value> {
    let arguments = expression["arguments"]
        .as_array()
        .ok_or_else(|| fault("Arguments are required"))?;
    let mut values = Vec::with_capacity(arguments.len());
    let mut bytes = 0;
    for argument in arguments {
        let value = evaluate(argument, input)?;
        bytes += crate::StableJson::toVec(&value).expect("JSON").len();
        if bytes > VALUE_LIMIT {
            return Err(Fault::new(
                "workflow.valueLimit",
                "Expression intermediate values exceed byte limit",
            ));
        }
        values.push(value);
    }
    match kind {
        "array" => Ok(Value::Array(values)),
        "object" => {
            let keys = expression["keys"]
                .as_array()
                .ok_or_else(|| fault("Object keys are required"))?;
            keys.iter()
                .zip(values)
                .map(|(key, value)| {
                    Ok((
                        key.as_str()
                            .ok_or_else(|| fault("Object key must be text"))?
                            .to_owned(),
                        value,
                    ))
                })
                .collect::<Result<serde_json::Map<_, _>>>()
                .map(Value::Object)
        }
        "equal" => Ok(json!(values[0] == values[1])),
        "not" => Ok(json!(!boolean(&values[0])?)),
        "and" | "or" => {
            let booleans = values.iter().map(boolean).collect::<Result<Vec<_>>>()?;
            Ok(json!(if kind == "and" {
                booleans.iter().all(|value| *value)
            } else {
                booleans.iter().any(|value| *value)
            }))
        }
        "json" => Ok(Value::String(
            crate::StableJson::toString(&values[0]).expect("JSON"),
        )),
        "template" => {
            let mut text = String::new();
            for value in values {
                text.push_str(value.as_str().ok_or_else(|| {
                    fault("Template arguments must be strings; use json explicitly")
                })?);
            }
            Ok(Value::String(text))
        }
        _ => Err(fault("Unknown expression operation")),
    }
}
