//! JSON result decoding preserves duplicate-key evidence until validation.
use super::*;
use serde::de::{DeserializeSeed, Error, MapAccess, SeqAccess, Visitor};

struct Seed(usize);
impl<'de> DeserializeSeed<'de> for Seed {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        Deserializer: D,
    ) -> std::result::Result<Value, D::Error> {
        if self.0 > LimitWorkflowSchemaDepth as usize {
            return Err(D::Error::custom("JSON result exceeds nesting limit"));
        }
        Deserializer.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for Seed {
    type Value = Value;

    fn expecting(&self, Formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Formatter.write_str("one bounded JSON value without duplicate object keys")
    }
    fn visit_unit<E: Error>(self) -> std::result::Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E: Error>(self, Value: bool) -> std::result::Result<Value, E> {
        Ok(Value.into())
    }
    fn visit_i64<E: Error>(self, Value: i64) -> std::result::Result<Value, E> {
        Ok(Value.into())
    }
    fn visit_u64<E: Error>(self, Value: u64) -> std::result::Result<Value, E> {
        Ok(Value.into())
    }
    fn visit_f64<E: Error>(self, Value: f64) -> std::result::Result<Value, E> {
        serde_json::Number::from_f64(Value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("Non-finite JSON number"))
    }
    fn visit_str<E: Error>(self, Value: &str) -> std::result::Result<Value, E> {
        Ok(Value.into())
    }
    fn visit_string<E: Error>(self, Value: String) -> std::result::Result<Value, E> {
        Ok(Value.into())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut Access: A) -> std::result::Result<Value, A::Error> {
        let mut Values = Vec::new();
        while let Some(Value) = Access.next_element_seed(Seed(self.0 + 1))? {
            Values.push(Value);
        }
        Ok(Value::Array(Values))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut Access: A) -> std::result::Result<Value, A::Error> {
        let mut Values = serde_json::Map::new();
        while let Some(Key) = Access.next_key::<String>()? {
            if Values.contains_key(&Key) {
                return Err(A::Error::custom("Duplicate JSON object key"));
            }
            Values.insert(Key, Access.next_value_seed(Seed(self.0 + 1))?);
        }
        Ok(Value::Object(Values))
    }
}

pub(super) fn Parse(Text: &str) -> Result<Value> {
    if Text.len() > ValueLimit {
        return Err(Fault::New(
            "Workflow.ValueLimit",
            "JSON result exceeds its byte limit",
        ));
    }
    let mut Decoder = serde_json::Deserializer::from_str(Text);
    let Value = Seed(0)
        .deserialize(&mut Decoder)
        .map_err(|Error| Diagnostic("Workflow.ResultJson", Error))?;
    Decoder
        .end()
        .map_err(|Error| Diagnostic("Workflow.ResultJson", Error))?;
    Bounded(&Value)?;
    Ok(Value)
}
