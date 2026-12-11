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
    fn serialize<S: ser::Serializer>(&self, Serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Null => Serializer.serialize_unit(),
            Self::Bool(Value) => Serializer.serialize_bool(*Value),
            Self::I(Value) => Serializer.serialize_i128(*Value),
            Self::U(Value) => Serializer.serialize_u128(*Value),
            Self::F32(Value) => Serializer.serialize_f32(*Value),
            Self::F64(Value) => Serializer.serialize_f64(*Value),
            Self::Text(Value) => Serializer.serialize_str(Value),
            Self::Array(Value) => Value.serialize(Serializer),
            Self::Map(Value) => Value.serialize(Serializer),
            Self::Struct(Fields) => {
                let mut Map = Serializer.serialize_map(Some(Fields.len()))?;
                for (Key, Value) in Fields {
                    Map.serialize_entry(Key, Value)?;
                }
                Map.end()
            }
        }
    }
}
struct Tree;
struct Array(Vec<Node>);
struct Map {
    Values: BTreeMap<String, Node>,
    Key: Option<String>,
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
    fn serialize_bool(self, Value: bool) -> Result<Node> {
        Ok(Node::Bool(Value))
    }
    fn serialize_i8(self, Value: i8) -> Result<Node> {
        self.serialize_i128(Value.into())
    }
    fn serialize_i16(self, Value: i16) -> Result<Node> {
        self.serialize_i128(Value.into())
    }
    fn serialize_i32(self, Value: i32) -> Result<Node> {
        self.serialize_i128(Value.into())
    }
    fn serialize_i64(self, Value: i64) -> Result<Node> {
        self.serialize_i128(Value.into())
    }
    fn serialize_i128(self, Value: i128) -> Result<Node> {
        Ok(Node::I(Value))
    }
    fn serialize_u8(self, Value: u8) -> Result<Node> {
        self.serialize_u128(Value.into())
    }
    fn serialize_u16(self, Value: u16) -> Result<Node> {
        self.serialize_u128(Value.into())
    }
    fn serialize_u32(self, Value: u32) -> Result<Node> {
        self.serialize_u128(Value.into())
    }
    fn serialize_u64(self, Value: u64) -> Result<Node> {
        self.serialize_u128(Value.into())
    }
    fn serialize_u128(self, Value: u128) -> Result<Node> {
        Ok(Node::U(Value))
    }
    fn serialize_f32(self, Value: f32) -> Result<Node> {
        Ok(Node::F32(Value))
    }
    fn serialize_f64(self, Value: f64) -> Result<Node> {
        Ok(Node::F64(Value))
    }
    fn serialize_char(self, Value: char) -> Result<Node> {
        Ok(Node::Text(Value.to_string()))
    }
    fn serialize_str(self, Value: &str) -> Result<Node> {
        Ok(Node::Text(Value.into()))
    }
    fn serialize_bytes(self, Value: &[u8]) -> Result<Node> {
        Ok(Node::Array(
            Value.iter().map(|Byte| Node::U((*Byte).into())).collect(),
        ))
    }
    fn serialize_none(self) -> Result<Node> {
        Ok(Node::Null)
    }
    fn serialize_some<T: Serialize + ?Sized>(self, Value: &T) -> Result<Node> {
        Value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Node> {
        Ok(Node::Null)
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Node> {
        Ok(Node::Null)
    }
    fn serialize_unit_variant(self, _: &'static str, _: u32, Value: &'static str) -> Result<Node> {
        Ok(Node::Text(Value.into()))
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        Value: &T,
    ) -> Result<Node> {
        Value.serialize(self)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        Name: &'static str,
        Value: &T,
    ) -> Result<Node> {
        Ok(Node::Struct(vec![(Name.into(), Value.serialize(Tree)?)]))
    }
    fn serialize_seq(self, Len: Option<usize>) -> Result<Array> {
        // A sequence of unknown length starts empty; the capacity is only a hint.
        Ok(Array(Vec::with_capacity(Len.unwrap_or(0))))
    }
    fn serialize_tuple(self, Len: usize) -> Result<Array> {
        self.serialize_seq(Some(Len))
    }
    fn serialize_tuple_struct(self, _: &'static str, Len: usize) -> Result<Array> {
        self.serialize_seq(Some(Len))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        Name: &'static str,
        Len: usize,
    ) -> Result<TupleVariant> {
        Ok(TupleVariant(Name, Array(Vec::with_capacity(Len))))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Map> {
        Ok(Map {
            Values: BTreeMap::new(),
            Key: None,
        })
    }
    fn serialize_struct(self, _: &'static str, Len: usize) -> Result<Object> {
        Ok(Object(Vec::with_capacity(Len)))
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        Name: &'static str,
        Len: usize,
    ) -> Result<StructVariant> {
        Ok(StructVariant(Name, Object(Vec::with_capacity(Len))))
    }
}
impl SerializeSeq for Array {
    type Ok = Node;
    type Error = Error;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, Value: &T) -> Result<()> {
        self.0.push(Value.serialize(Tree)?);
        Ok(())
    }
    fn end(self) -> Result<Node> {
        Ok(Node::Array(self.0))
    }
}
impl SerializeTuple for Array {
    type Ok = Node;
    type Error = Error;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, Value: &T) -> Result<()> {
        SerializeSeq::serialize_element(self, Value)
    }
    fn end(self) -> Result<Node> {
        SerializeSeq::end(self)
    }
}
impl SerializeTupleStruct for Array {
    type Ok = Node;
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, Value: &T) -> Result<()> {
        SerializeSeq::serialize_element(self, Value)
    }
    fn end(self) -> Result<Node> {
        SerializeSeq::end(self)
    }
}
impl SerializeTupleVariant for TupleVariant {
    type Ok = Node;
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, Value: &T) -> Result<()> {
        SerializeSeq::serialize_element(&mut self.1, Value)
    }
    fn end(self) -> Result<Node> {
        Ok(Node::Struct(vec![(self.0.into(), Node::Array(self.1.0))]))
    }
}
impl SerializeMap for Map {
    type Ok = Node;
    type Error = Error;
    fn serialize_key<T: Serialize + ?Sized>(&mut self, Value: &T) -> Result<()> {
        self.Key = Some(match Value.serialize(Tree)? {
            Node::Text(Value) => Value,
            Node::I(Value) => Value.to_string(),
            Node::U(Value) => Value.to_string(),
            Node::Bool(Value) => Value.to_string(),
            _ => {
                return Err(ser::Error::custom(
                    "JSON object key must be a string or integer",
                ));
            }
        });
        Ok(())
    }
    fn serialize_value<T: Serialize + ?Sized>(&mut self, Value: &T) -> Result<()> {
        let Key = self
            .Key
            .take()
            .ok_or_else(|| ser::Error::custom("JSON map value has no key"))?;
        if self.Values.insert(Key, Value.serialize(Tree)?).is_some() {
            return Err(ser::Error::custom("Duplicate JSON map key"));
        }
        Ok(())
    }
    fn end(self) -> Result<Node> {
        if self.Key.is_some() {
            return Err(ser::Error::custom("JSON map key has no value"));
        }
        Ok(Node::Map(self.Values))
    }
}
impl SerializeStruct for Object {
    type Ok = Node;
    type Error = Error;
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        Key: &'static str,
        Value: &T,
    ) -> Result<()> {
        self.0.push((Key.into(), Value.serialize(Tree)?));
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
        Key: &'static str,
        Value: &T,
    ) -> Result<()> {
        SerializeStruct::serialize_field(&mut self.1, Key, Value)
    }
    fn end(self) -> Result<Node> {
        Ok(Node::Struct(vec![(self.0.into(), Node::Struct(self.1.0))]))
    }
}
pub fn ToVec<T: Serialize + ?Sized>(Value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(&Value.serialize(Tree)?)
}
pub fn ToString<T: Serialize + ?Sized>(Value: &T) -> Result<String> {
    serde_json::to_string(&Value.serialize(Tree)?)
}
pub fn Digest<T: Serialize + ?Sized>(Value: &T) -> String {
    crate::HashBytes(&ToVec(Value).expect("JSON value"))
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Request {
        Z: serde_json::Value,
        A: u64,
        Tail: Vec<serde_json::Value>,
    }
    #[test]
    fn HistoricalStructOrderAndSortedNestedMapsDoNotDependOnDependencyFeatures() {
        let Value: serde_json::Value =
            serde_json::from_str(r#"{"z":2,"a":{"z":3,"a":"星"}}"#).unwrap();
        let Request = Request {
            Z: Value.clone(),
            A: 1,
            Tail: vec![Value],
        };
        assert_eq!(
            ToString(&Request).unwrap(),
            r#"{"z":{"a":{"a":"星","z":3},"z":2},"a":1,"tail":[{"a":{"a":"星","z":3},"z":2}]}"#
        );
        // In contrast, a JSON object made from a typed request has always been
        // a sorted map in the legacy Runtime, not a declaration-ordered struct.
        assert!(
            ToString(&serde_json::to_value(Request).unwrap())
                .unwrap()
                .starts_with(r#"{"a":1,"tail""#)
        );
    }
    #[test]
    fn EnumAndNumericRepresentationsPreserveTheExistingJsonContract() {
        #[derive(Serialize)]
        #[serde(rename_all_fields = "camelCase")]
        enum E {
            Unit,
            New(u32),
            Tuple(f32, u128),
            Fields { Z: i128, A: bool },
        }
        for Value in [
            E::Unit,
            E::New(7),
            E::Tuple(0.1, u128::MAX),
            E::Fields {
                Z: i128::MIN,
                A: true,
            },
        ] {
            assert_eq!(
                ToString(&Value).unwrap(),
                serde_json::to_string(&Value).unwrap()
            );
        }
        assert_eq!(ToString(&f64::INFINITY).unwrap(), "null");
    }
    #[test]
    fn PersistedToolRequestsRetainPreIndexBytes() {
        let Call = ArmillaryProtocol::ToolCall {
            Id: "Call".into(),
            Name: "Write".into(),
            Arguments: serde_json::from_str(r#"{"z":2,"a":1}"#).unwrap(),
        };
        let Legacy = br#"{"id":"call","name":"Write","arguments":{"a":1,"z":2}}"#;
        assert_eq!(ToVec(&Call).unwrap(), Legacy);
        assert_eq!(Digest(&Call), crate::HashBytes(Legacy));
        let Value = serde_json::to_value(&Call).unwrap();
        assert_eq!(
            ToString(&Value).unwrap(),
            r#"{"arguments":{"a":1,"z":2},"id":"call","name":"Write"}"#
        );
    }
}
