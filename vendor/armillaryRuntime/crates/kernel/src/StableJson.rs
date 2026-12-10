//! Preserve the pre-index Runtime's JSON bytes even when another dependency
//! enables serde_json/preserve_order. Dynamic maps sort by key; typed structs
//! retain declaration order. Sorting every object after serialization would
//! silently change historical hashes of typed requests and snapshots.
use serde::{
    Serialize,
    ser::{
        self, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant, SerializeTuple,
        SerializeTupleStruct, SerializeTupleVariant,
    },
};
use std::collections::BTreeMap;
type Error = serde_json::Error;
type Result<T> = std::result::Result<T, Error>;

enum Node {
    Null,
    Bool(bool),
    I(i128),
    U(u128),
    F32(f32),
    F64(f64),
    Text(String),
    Array(Vec<Node>),
    Map(BTreeMap<String, Node>),
    Struct(Vec<(String, Node)>),
}
impl Serialize for Node {
    fn serialize<S: ser::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Null => serializer.serialize_unit(),
            Self::Bool(value) => serializer.serialize_bool(*value),
            Self::I(value) => serializer.serialize_i128(*value),
            Self::U(value) => serializer.serialize_u128(*value),
            Self::F32(value) => serializer.serialize_f32(*value),
            Self::F64(value) => serializer.serialize_f64(*value),
            Self::Text(value) => serializer.serialize_str(value),
            Self::Array(value) => value.serialize(serializer),
            Self::Map(value) => value.serialize(serializer),
            Self::Struct(fields) => {
                let mut map = serializer.serialize_map(Some(fields.len()))?;
                for (key, value) in fields {
                    map.serialize_entry(key, value)?;
                }
                map.end()
            }
        }
    }
}
struct Tree;
struct Array(Vec<Node>);
struct Map {
    values: BTreeMap<String, Node>,
    key: Option<String>,
}
struct Object(Vec<(String, Node)>);
struct TupleVariant(&'static str, Array);
struct StructVariant(&'static str, Object);
impl ser::Serializer for Tree {
    type Ok = Node;
    type Error = Error;
    type SerializeSeq = Array;
    type SerializeTuple = Array;
    type SerializeTupleStruct = Array;
    type SerializeTupleVariant = TupleVariant;
    type SerializeMap = Map;
    type SerializeStruct = Object;
    type SerializeStructVariant = StructVariant;
    fn serialize_bool(self, value: bool) -> Result<Node> {
        Ok(Node::Bool(value))
    }
    fn serialize_i8(self, value: i8) -> Result<Node> {
        self.serialize_i128(value.into())
    }
    fn serialize_i16(self, value: i16) -> Result<Node> {
        self.serialize_i128(value.into())
    }
    fn serialize_i32(self, value: i32) -> Result<Node> {
        self.serialize_i128(value.into())
    }
    fn serialize_i64(self, value: i64) -> Result<Node> {
        self.serialize_i128(value.into())
    }
    fn serialize_i128(self, value: i128) -> Result<Node> {
        Ok(Node::I(value))
    }
    fn serialize_u8(self, value: u8) -> Result<Node> {
        self.serialize_u128(value.into())
    }
    fn serialize_u16(self, value: u16) -> Result<Node> {
        self.serialize_u128(value.into())
    }
    fn serialize_u32(self, value: u32) -> Result<Node> {
        self.serialize_u128(value.into())
    }
    fn serialize_u64(self, value: u64) -> Result<Node> {
        self.serialize_u128(value.into())
    }
    fn serialize_u128(self, value: u128) -> Result<Node> {
        Ok(Node::U(value))
    }
    fn serialize_f32(self, value: f32) -> Result<Node> {
        Ok(Node::F32(value))
    }
    fn serialize_f64(self, value: f64) -> Result<Node> {
        Ok(Node::F64(value))
    }
    fn serialize_char(self, value: char) -> Result<Node> {
        Ok(Node::Text(value.to_string()))
    }
    fn serialize_str(self, value: &str) -> Result<Node> {
        Ok(Node::Text(value.into()))
    }
    fn serialize_bytes(self, value: &[u8]) -> Result<Node> {
        Ok(Node::Array(
            value.iter().map(|byte| Node::U((*byte).into())).collect(),
        ))
    }
    fn serialize_none(self) -> Result<Node> {
        Ok(Node::Null)
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Node> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Node> {
        Ok(Node::Null)
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Node> {
        Ok(Node::Null)
    }
    fn serialize_unit_variant(self, _: &'static str, _: u32, value: &'static str) -> Result<Node> {
        Ok(Node::Text(value.into()))
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Node> {
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        value: &T,
    ) -> Result<Node> {
        Ok(Node::Struct(vec![(name.into(), value.serialize(Tree)?)]))
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<Array> {
        // A sequence of unknown length starts empty; the capacity is only a hint.
        Ok(Array(Vec::with_capacity(len.unwrap_or(0))))
    }
    fn serialize_tuple(self, len: usize) -> Result<Array> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<Array> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        len: usize,
    ) -> Result<TupleVariant> {
        Ok(TupleVariant(name, Array(Vec::with_capacity(len))))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Map> {
        Ok(Map {
            values: BTreeMap::new(),
            key: None,
        })
    }
    fn serialize_struct(self, _: &'static str, len: usize) -> Result<Object> {
        Ok(Object(Vec::with_capacity(len)))
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        len: usize,
    ) -> Result<StructVariant> {
        Ok(StructVariant(name, Object(Vec::with_capacity(len))))
    }
}
impl SerializeSeq for Array {
    type Ok = Node;
    type Error = Error;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        self.0.push(value.serialize(Tree)?);
        Ok(())
    }
    fn end(self) -> Result<Node> {
        Ok(Node::Array(self.0))
    }
}
impl SerializeTuple for Array {
    type Ok = Node;
    type Error = Error;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Node> {
        SerializeSeq::end(self)
    }
}
impl SerializeTupleStruct for Array {
    type Ok = Node;
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Node> {
        SerializeSeq::end(self)
    }
}
impl SerializeTupleVariant for TupleVariant {
    type Ok = Node;
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        SerializeSeq::serialize_element(&mut self.1, value)
    }
    fn end(self) -> Result<Node> {
        Ok(Node::Struct(vec![(self.0.into(), Node::Array(self.1.0))]))
    }
}
impl SerializeMap for Map {
    type Ok = Node;
    type Error = Error;
    fn serialize_key<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        self.key = Some(match value.serialize(Tree)? {
            Node::Text(value) => value,
            Node::I(value) => value.to_string(),
            Node::U(value) => value.to_string(),
            Node::Bool(value) => value.to_string(),
            _ => {
                return Err(ser::Error::custom(
                    "JSON object key must be a string or integer",
                ));
            }
        });
        Ok(())
    }
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        let key = self
            .key
            .take()
            .ok_or_else(|| ser::Error::custom("JSON map value has no key"))?;
        if self.values.insert(key, value.serialize(Tree)?).is_some() {
            return Err(ser::Error::custom("Duplicate JSON map key"));
        }
        Ok(())
    }
    fn end(self) -> Result<Node> {
        if self.key.is_some() {
            return Err(ser::Error::custom("JSON map key has no value"));
        }
        Ok(Node::Map(self.values))
    }
}
impl SerializeStruct for Object {
    type Ok = Node;
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<()> {
        self.0.push((key.into(), value.serialize(Tree)?));
        Ok(())
    }
    fn end(self) -> Result<Node> {
        Ok(Node::Struct(self.0))
    }
}
impl SerializeStructVariant for StructVariant {
    type Ok = Node;
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<()> {
        SerializeStruct::serialize_field(&mut self.1, key, value)
    }
    fn end(self) -> Result<Node> {
        Ok(Node::Struct(vec![(self.0.into(), Node::Struct(self.1.0))]))
    }
}
pub fn toVec<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(&value.serialize(Tree)?)
}
pub fn toString<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    serde_json::to_string(&value.serialize(Tree)?)
}
pub fn digest<T: Serialize + ?Sized>(value: &T) -> String {
    crate::HashBytes(&toVec(value).expect("JSON value"))
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[derive(Serialize)]
    struct Request {
        z: serde_json::Value,
        a: u64,
        tail: Vec<serde_json::Value>,
    }
    #[test]
    fn historicalStructOrderAndSortedNestedMapsDoNotDependOnDependencyFeatures() {
        let value: serde_json::Value =
            serde_json::from_str(r#"{"z":2,"a":{"z":3,"a":"星"}}"#).unwrap();
        let request = Request {
            z: value.clone(),
            a: 1,
            tail: vec![value],
        };
        assert_eq!(
            toString(&request).unwrap(),
            r#"{"z":{"a":{"a":"星","z":3},"z":2},"a":1,"tail":[{"a":{"a":"星","z":3},"z":2}]}"#
        );
        // In contrast, a JSON object made from a typed request has always been
        // a sorted map in the legacy Runtime, not a declaration-ordered struct.
        assert!(
            toString(&serde_json::to_value(request).unwrap())
                .unwrap()
                .starts_with(r#"{"a":1,"tail""#)
        );
    }
    #[test]
    fn enumAndNumericRepresentationsPreserveTheExistingJsonContract() {
        #[derive(Serialize)]
        enum E {
            Unit,
            New(u32),
            Tuple(f32, u128),
            Fields { z: i128, a: bool },
        }
        for value in [
            E::Unit,
            E::New(7),
            E::Tuple(0.1, u128::MAX),
            E::Fields {
                z: i128::MIN,
                a: true,
            },
        ] {
            assert_eq!(
                toString(&value).unwrap(),
                serde_json::to_string(&value).unwrap()
            );
        }
        assert_eq!(toString(&f64::INFINITY).unwrap(), "null");
    }
    #[test]
    fn persistedToolRequestsRetainPreIndexBytes() {
        let call = ArmillaryProtocol::ToolCall {
            id: "call".into(),
            name: "Write".into(),
            arguments: serde_json::from_str(r#"{"z":2,"a":1}"#).unwrap(),
        };
        let legacy = br#"{"id":"call","name":"Write","arguments":{"a":1,"z":2}}"#;
        assert_eq!(toVec(&call).unwrap(), legacy);
        assert_eq!(digest(&call), crate::HashBytes(legacy));
        let value = serde_json::to_value(&call).unwrap();
        assert_eq!(
            toString(&value).unwrap(),
            r#"{"arguments":{"a":1,"z":2},"id":"call","name":"Write"}"#
        );
    }
}
