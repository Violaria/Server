//! Bounded pure expressions. No implicit coercion or execution authority.
use super::*;

fn Fault(Message: &str) -> Fault {
    Fault::New("Workflow.Expression", Message)
}
pub(super) fn Validate(Expression: &Value) -> Result<()> {
    Bounded(Expression)?;
    let mut Count = 0;
    Measure(Expression, 0, &mut Count)?;
    ArmillaryProtocol::ValidateDocument("WorkflowExpression", Expression)
        .map_err(|Error| Fault(&Error))
}
fn Measure(Expression: &Value, Depth: u64, Count: &mut u64) -> Result<()> {
    *Count += 1;
    if Depth > LimitWorkflowExpressionDepth || *Count > LimitWorkflowExpressionNodes {
        return Err(Fault::New(
            "Workflow.ExpressionLimit",
            "Expression exceeds depth or node limit",
        ));
    }
    if Expression["Kind"] == "Object"
        && Expression["Keys"].as_array().map(Vec::len)
            != Expression["Arguments"].as_array().map(Vec::len)
    {
        return Err(Fault("Object keys and arguments must have equal lengths"));
    }
    if Expression["Kind"] == "Input" {
        let Pointer = Expression["Pointer"]
            .as_str()
            .ok_or_else(|| Fault("Input pointer is missing"))?;
        let mut Characters = Pointer.chars();
        while let Some(Character) = Characters.next() {
            if Character == '~' && !matches!(Characters.next(), Some('0' | '1')) {
                return Err(Fault("Invalid JSON Pointer escape"));
            }
        }
    }
    if let Some(Arguments) = Expression["Arguments"].as_array() {
        for Argument in Arguments {
            Measure(Argument, Depth + 1, Count)?;
        }
    }
    Ok(())
}
pub(super) fn Evaluate(Expression: &Value, Input: &Value) -> Result<Value> {
    let Kind = Expression["Kind"]
        .as_str()
        .ok_or_else(|| Fault("Expression kind is missing"))?;
    let Value = match Kind {
        "Literal" => Expression
            .get("Value")
            .cloned()
            .ok_or_else(|| Fault("Literal value is missing"))?,
        "Input" => Input
            .pointer(
                Expression["Pointer"]
                    .as_str()
                    .ok_or_else(|| Fault("Input pointer is missing"))?,
            )
            .cloned()
            .ok_or_else(|| Fault("Input pointer does not exist"))?,
        _ => Operation(Kind, Expression, Input)?,
    };
    Bounded(&Value)?;
    Ok(Value)
}
fn Boolean(Value: &Value) -> Result<bool> {
    Value
        .as_bool()
        .ok_or_else(|| Fault("Boolean operand is required"))
}
pub(super) fn Inferred(Expression: &Value, InputSchema: &Value) -> Result<Value> {
    let Kind = Expression["Kind"]
        .as_str()
        .ok_or_else(|| Fault("Expression kind is missing"))?;
    match Kind {
        "Literal" => return Ok(Contracts::LiteralSchema(&Expression["Value"])),
        "Input" => {
            return Ok(Contracts::FieldSchema(
                InputSchema,
                Expression["Pointer"]
                    .as_str()
                    .ok_or_else(|| Fault("Input pointer is missing"))?,
            ));
        }
        _ => {}
    }
    let Arguments = Expression["Arguments"]
        .as_array()
        .ok_or_else(|| Fault("Arguments are required"))?
        .iter()
        .map(|Argument| Inferred(Argument, InputSchema))
        .collect::<Result<Vec<_>>>()?;
    let Expected = match Kind {
        "Not" | "And" | "Or" => Some("boolean"),
        "Template" => Some("string"),
        _ => None,
    };
    if let Some(Expected) = Expected
        && Arguments
            .iter()
            .any(|Schema| !Contracts::Compatible(Schema, &json!({"type":Expected})))
    {
        return Err(Fault(
            "Expression operand has an incompatible declared type",
        ));
    }
    Ok(match Kind {
        "Object" => {
            let Keys = Expression["Keys"]
                .as_array()
                .ok_or_else(|| Fault("Object keys are required"))?;
            let Properties = Keys
                .iter()
                .zip(Arguments)
                .map(|(Key, Value)| {
                    Ok((
                        Key.as_str()
                            .ok_or_else(|| Fault("Object key must be text"))?
                            .to_owned(),
                        Value,
                    ))
                })
                .collect::<Result<serde_json::Map<_, _>>>()?;
            json!({"type":"object","properties":Properties})
        }
        "Array" => json!({"type":"array"}),
        "Equal" | "Not" | "And" | "Or" => json!({"type":"boolean"}),
        "Template" | "Json" => json!({"type":"string"}),
        _ => return Err(Fault("Unknown expression operation")),
    })
}
fn Operation(Kind: &str, Expression: &Value, Input: &Value) -> Result<Value> {
    let Arguments = Expression["Arguments"]
        .as_array()
        .ok_or_else(|| Fault("Arguments are required"))?;
    let mut Values = Vec::with_capacity(Arguments.len());
    let mut Bytes = 0;
    for Argument in Arguments {
        let Value = Evaluate(Argument, Input)?;
        Bytes += crate::StableJson::ToVec(&Value).expect("JSON").len();
        if Bytes > ValueLimit {
            return Err(Fault::New(
                "Workflow.ValueLimit",
                "Expression intermediate values exceed byte limit",
            ));
        }
        Values.push(Value);
    }
    match Kind {
        "Array" => Ok(Value::Array(Values)),
        "Object" => {
            let Keys = Expression["Keys"]
                .as_array()
                .ok_or_else(|| Fault("Object keys are required"))?;
            Keys.iter()
                .zip(Values)
                .map(|(Key, Value)| {
                    Ok((
                        Key.as_str()
                            .ok_or_else(|| Fault("Object key must be text"))?
                            .to_owned(),
                        Value,
                    ))
                })
                .collect::<Result<serde_json::Map<_, _>>>()
                .map(Value::Object)
        }
        "Equal" => Ok(json!(Values[0] == Values[1])),
        "Not" => Ok(json!(!Boolean(&Values[0])?)),
        "And" | "Or" => {
            let Booleans = Values.iter().map(Boolean).collect::<Result<Vec<_>>>()?;
            Ok(json!(if Kind == "And" {
                Booleans.iter().all(|Value| *Value)
            } else {
                Booleans.iter().any(|Value| *Value)
            }))
        }
        "Json" => Ok(Value::String(
            crate::StableJson::ToString(&Values[0]).expect("JSON"),
        )),
        "Template" => {
            let mut Text = String::new();
            for Value in Values {
                Text.push_str(Value.as_str().ok_or_else(|| {
                    Fault("Template arguments must be strings; use json explicitly")
                })?);
            }
            Ok(Value::String(Text))
        }
        _ => Err(Fault("Unknown expression operation")),
    }
}
