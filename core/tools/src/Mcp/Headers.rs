use super::Config::Fault;
use ArmillaryServerPorts::Result;
use base64::Engine;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;
use std::collections::BTreeSet;

pub(super) fn Fields(Schema: &Value) -> Result<Vec<(Vec<String>, HeaderName, String)>> {
    fn Walk(
        Value: &Value,
        Path: &[String],
        Reachable: bool,
        Out: &mut Vec<(Vec<String>, HeaderName, String)>,
        Seen: &mut BTreeSet<String>,
    ) -> Result<()> {
        if let Some(Header) = Value.get("x-mcp-header") {
            let Name = Header
                .as_str()
                .filter(|Text| !Text.is_empty() && Text.len() <= 128)
                .ok_or_else(|| Fault("Mcp.Protocol", "Invalid MCP parameter header"))?;
            HeaderName::from_bytes(Name.as_bytes())
                .map_err(|_| Fault("Mcp.Protocol", "Invalid MCP parameter header"))?;
            let Kind = Value["type"]
                .as_str()
                .ok_or_else(|| Fault("Mcp.Protocol", "Invalid MCP parameter header annotation"))?;
            if !Reachable
                || Path.is_empty()
                || !["string", "integer", "boolean"].contains(&Kind)
                || !Seen.insert(Name.to_ascii_lowercase())
            {
                return Err(Fault(
                    "Mcp.Protocol",
                    "Invalid MCP parameter header annotation",
                ));
            }
            let Name = HeaderName::from_bytes(format!("mcp-param-{Name}").as_bytes())
                .map_err(|_| Fault("Mcp.Protocol", "Invalid MCP parameter header"))?;
            Out.push((Path.to_vec(), Name, Kind.into()));
        }
        match Value {
            Value::Object(Map) => {
                for (Key, Value) in Map {
                    if Key == "properties" {
                        if let Some(Props) = Value.as_object() {
                            for (Name, Child) in Props {
                                let mut Path = Path.to_vec();
                                Path.push(Name.clone());
                                Walk(Child, &Path, Reachable, Out, Seen)?;
                            }
                        }
                    } else {
                        Walk(Value, Path, false, Out, Seen)?;
                    }
                }
            }
            Value::Array(Items) => {
                for Item in Items {
                    Walk(Item, Path, false, Out, Seen)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    let mut Out = vec![];
    Walk(Schema, &[], true, &mut Out, &mut BTreeSet::new())?;
    Ok(Out)
}
pub(super) fn Encoded(Value: &str) -> Result<HeaderValue> {
    let Plain = Value.trim() == Value
        && Value.bytes().all(|Byte| (32..=126).contains(&Byte))
        && !(Value.starts_with("=?base64?") && Value.ends_with("?="));
    let Value = if Plain {
        Value.into()
    } else {
        format!(
            "=?base64?{}?=",
            base64::engine::general_purpose::STANDARD.encode(Value)
        )
    };
    if Value.len() > 16384 {
        return Err(Fault("Mcp.Limit", "MCP header exceeds its limit"));
    }
    HeaderValue::from_str(&Value).map_err(|_| Fault("Mcp.Protocol", "Cannot encode MCP header"))
}
pub(super) fn Arguments(Schema: &Value, Args: &Value) -> Result<HeaderMap> {
    let mut Headers = HeaderMap::new();
    let mut Size = 0;
    for (Path, Name, Kind) in Fields(Schema)? {
        let mut Value = Some(Args);
        for Path in Path {
            Value = Value.and_then(|Value| Value.get(&Path));
        }
        let Some(Value) = Value.filter(|Value| !Value.is_null()) else {
            continue;
        };
        let Text = match Kind.as_str() {
            "string" => Value.as_str().map(str::to_owned),
            "boolean" => Value.as_bool().map(|Flag| Flag.to_string()),
            "integer" => Value
                .as_i64()
                .filter(|Number| {
                    Number.unsigned_abs() <= ArmillaryServerPorts::Limits::ExactInteger
                })
                .map(|Number| Number.to_string()),
            _ => None,
        }
        .ok_or_else(|| {
            Fault(
                "Mcp.Protocol",
                "MCP header argument has an invalid type or range",
            )
        })?;
        let Value = Encoded(&Text)?;
        Size += Value.len() + Name.as_str().len();
        if Size > 32768 {
            return Err(Fault("Mcp.Limit", "MCP headers exceed their total limit"));
        }
        Headers.insert(Name, Value);
    }
    Ok(Headers)
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn NestedHeadersPreserveValuesAndRejectAmbiguousPaths() {
        let Schema = json!({"type":"object","properties":{"nested":{"type":"object","properties":{"text":{"type":"string","x-mcp-header":"text"},"count":{"type":"integer","x-mcp-header":"count"},"flag":{"type":"boolean","x-mcp-header":"flag"}}}}});
        let Result = Arguments(
            &Schema,
            &json!({"nested":{"text":"\t星月\n","count":-9007199254740991_i64,"flag":false}}),
        )
        .unwrap();
        assert_eq!(Result["mcp-param-text"], "=?base64?CeaYn+aciAo=?=");
        assert_eq!(Result["mcp-param-count"], "-9007199254740991");
        assert_eq!(Result["mcp-param-flag"], "false");
        assert!(Arguments(&Schema, &json!({"nested":{"count":9007199254740992_i64}})).is_err());
        assert!(Arguments(&Schema, &json!({})).unwrap().is_empty());
        assert!(Fields(&json!({"properties":{"x":{"type":"string","x-mcp-header":"X"},"y":{"type":"string","x-mcp-header":"x"}}})).is_err());
        assert!(Fields(&json!({"properties":{"x":{"type":"array","items":{"type":"string","x-mcp-header":"bad"}}}})).is_err());
        assert!(
            Fields(&json!({"allOf":[{"properties":{"x":{"type":"string","x-mcp-header":"bad"}}}]}))
                .is_err()
        );
        assert!(
            Encoded("a\tb")
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("=?base64?")
        );
        assert_ne!(Encoded("=?base64?YQ==?=").unwrap(), "=?base64?YQ==?=");
    }
}
