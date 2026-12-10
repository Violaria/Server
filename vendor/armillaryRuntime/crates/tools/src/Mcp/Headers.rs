use super::Config::fault;
use ArmillaryCore::Result;
use base64::Engine;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;
use std::collections::BTreeSet;

pub(super) fn fields(schema: &Value) -> Result<Vec<(Vec<String>, HeaderName, String)>> {
    fn walk(
        value: &Value,
        path: &[String],
        reachable: bool,
        out: &mut Vec<(Vec<String>, HeaderName, String)>,
        seen: &mut BTreeSet<String>,
    ) -> Result<()> {
        if let Some(header) = value.get("x-mcp-header") {
            let name = header
                .as_str()
                .filter(|text| !text.is_empty() && text.len() <= 128)
                .ok_or_else(|| fault("mcp.protocol", "Invalid MCP parameter header"))?;
            HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| fault("mcp.protocol", "Invalid MCP parameter header"))?;
            let kind = value["type"]
                .as_str()
                .ok_or_else(|| fault("mcp.protocol", "Invalid MCP parameter header annotation"))?;
            if !reachable
                || path.is_empty()
                || !["string", "integer", "boolean"].contains(&kind)
                || !seen.insert(name.to_ascii_lowercase())
            {
                return Err(fault(
                    "mcp.protocol",
                    "Invalid MCP parameter header annotation",
                ));
            }
            let name = HeaderName::from_bytes(format!("mcp-param-{name}").as_bytes())
                .map_err(|_| fault("mcp.protocol", "Invalid MCP parameter header"))?;
            out.push((path.to_vec(), name, kind.into()));
        }
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    if key == "properties" {
                        if let Some(props) = value.as_object() {
                            for (name, child) in props {
                                let mut path = path.to_vec();
                                path.push(name.clone());
                                walk(child, &path, reachable, out, seen)?;
                            }
                        }
                    } else {
                        walk(value, path, false, out, seen)?;
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, path, false, out, seen)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    let mut out = vec![];
    walk(schema, &[], true, &mut out, &mut BTreeSet::new())?;
    Ok(out)
}
pub(super) fn encoded(value: &str) -> Result<HeaderValue> {
    let plain = value.trim() == value
        && value.bytes().all(|byte| (32..=126).contains(&byte))
        && !(value.starts_with("=?base64?") && value.ends_with("?="));
    let value = if plain {
        value.into()
    } else {
        format!(
            "=?base64?{}?=",
            base64::engine::general_purpose::STANDARD.encode(value)
        )
    };
    if value.len() > 16384 {
        return Err(fault("mcp.limit", "MCP header exceeds its limit"));
    }
    HeaderValue::from_str(&value).map_err(|_| fault("mcp.protocol", "Cannot encode MCP header"))
}
pub(super) fn arguments(schema: &Value, args: &Value) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    let mut size = 0;
    for (path, name, kind) in fields(schema)? {
        let mut value = Some(args);
        for path in path {
            value = value.and_then(|value| value.get(&path));
        }
        let Some(value) = value.filter(|value| !value.is_null()) else {
            continue;
        };
        let text = match kind.as_str() {
            "string" => value.as_str().map(str::to_owned),
            "boolean" => value.as_bool().map(|flag| flag.to_string()),
            "integer" => value
                .as_i64()
                .filter(|number| number.unsigned_abs() <= ArmillaryCore::Limits::EXACT_INTEGER)
                .map(|number| number.to_string()),
            _ => None,
        }
        .ok_or_else(|| {
            fault(
                "mcp.protocol",
                "MCP header argument has an invalid type or range",
            )
        })?;
        let value = encoded(&text)?;
        size += value.len() + name.as_str().len();
        if size > 32768 {
            return Err(fault("mcp.limit", "MCP headers exceed their total limit"));
        }
        headers.insert(name, value);
    }
    Ok(headers)
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn nestedHeadersPreserveValuesAndRejectAmbiguousPaths() {
        let schema = json!({"type":"object","properties":{"nested":{"type":"object","properties":{"text":{"type":"string","x-mcp-header":"text"},"count":{"type":"integer","x-mcp-header":"count"},"flag":{"type":"boolean","x-mcp-header":"flag"}}}}});
        let result = arguments(
            &schema,
            &json!({"nested":{"text":"\t星月\n","count":-9007199254740991_i64,"flag":false}}),
        )
        .unwrap();
        assert_eq!(result["mcp-param-text"], "=?base64?CeaYn+aciAo=?=");
        assert_eq!(result["mcp-param-count"], "-9007199254740991");
        assert_eq!(result["mcp-param-flag"], "false");
        assert!(arguments(&schema, &json!({"nested":{"count":9007199254740992_i64}})).is_err());
        assert!(arguments(&schema, &json!({})).unwrap().is_empty());
        assert!(fields(&json!({"properties":{"x":{"type":"string","x-mcp-header":"X"},"y":{"type":"string","x-mcp-header":"x"}}})).is_err());
        assert!(fields(&json!({"properties":{"x":{"type":"array","items":{"type":"string","x-mcp-header":"bad"}}}})).is_err());
        assert!(
            fields(&json!({"allOf":[{"properties":{"x":{"type":"string","x-mcp-header":"bad"}}}]}))
                .is_err()
        );
        assert!(
            encoded("a\tb")
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("=?base64?")
        );
        assert_ne!(encoded("=?base64?YQ==?=").unwrap(), "=?base64?YQ==?=");
    }
}
