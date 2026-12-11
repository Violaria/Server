//! Compiled JSON Schema validators shared by content digest.
use crate::StableJson;
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, PoisonError},
};

/// Session snapshots pin a bounded set of tool, node and workflow schemas; the
/// oldest compiled entry leaves when a new one would exceed this count.
const Capacity: usize = 256;

#[derive(Default)]
struct Compiled {
    Entries: HashMap<String, Arc<jsonschema::Validator>>,
    Order: VecDeque<String>,
}

/// Owned by whoever validates against pinned schemas: a workflow `Registry`,
/// a Host. Nothing is shared between owners.
#[derive(Default)]
pub struct SchemaCache {
    Compiled: Mutex<Compiled>,
}

impl SchemaCache {
    /// A validator is a pure function of its schema, so equal canonical JSON
    /// shares one compilation. Callers apply their own admission rules before
    /// asking.
    pub fn Compiled(
        &self,
        Schema: &Value,
    ) -> std::result::Result<Arc<jsonschema::Validator>, String> {
        let Key = crate::Digest(&StableJson::ToVec(Schema).map_err(|Error| Error.to_string())?);
        if let Some(Found) = self.Lock().Entries.get(&Key) {
            return Ok(Found.clone());
        }
        // Compile outside the lock: concurrent first uses may compile twice, never block.
        let Validator =
            Arc::new(jsonschema::validator_for(Schema).map_err(|Error| Error.to_string())?);
        let mut Cache = self.Lock();
        if let Some(Found) = Cache.Entries.get(&Key) {
            return Ok(Found.clone());
        }
        if Cache.Order.len() == Capacity
            && let Some(Oldest) = Cache.Order.pop_front()
        {
            Cache.Entries.remove(&Oldest);
        }
        Cache.Order.push_back(Key.clone());
        Cache.Entries.insert(Key, Validator.clone());
        Ok(Validator)
    }
    fn Lock(&self) -> std::sync::MutexGuard<'_, Compiled> {
        // The map is consistent between statements; a panicking holder leaves it usable.
        self.Compiled.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn EqualSchemasShareOneValidatorRegardlessOfKeyOrder() {
        let Cache = SchemaCache::default();
        let First = Cache
            .Compiled(&json!({"type":"object","required":["a"]}))
            .unwrap();
        let Second = Cache
            .Compiled(&serde_json::from_str(r#"{"required":["a"],"type":"object"}"#).unwrap())
            .unwrap();
        assert!(Arc::ptr_eq(&First, &Second));
        assert!(!First.is_valid(&json!({})));
    }

    #[test]
    fn TheCacheStaysBoundedAndEvictedSchemasStillValidate() {
        let Cache = SchemaCache::default();
        let First = json!({"const":0});
        let Original = Cache.Compiled(&First).unwrap();
        for Index in 1..=Capacity {
            Cache.Compiled(&json!({"const":Index})).unwrap();
        }
        assert_eq!(Cache.Lock().Entries.len(), Capacity);
        assert_eq!(Cache.Lock().Order.len(), Capacity);
        let Again = Cache.Compiled(&First).unwrap();
        assert!(!Arc::ptr_eq(&Original, &Again));
        assert!(Again.is_valid(&json!(0)));
    }

    #[test]
    fn AnInvalidSchemaIsReportedAndNotRetained() {
        let Cache = SchemaCache::default();
        assert!(Cache.Compiled(&json!({"type":"no-such-type"})).is_err());
        assert!(Cache.Lock().Entries.is_empty());
    }

    #[test]
    fn OwnersDoNotShareCompilations() {
        let Schema = json!({"type":"string"});
        let First = SchemaCache::default().Compiled(&Schema).unwrap();
        let Second = SchemaCache::default().Compiled(&Schema).unwrap();
        assert!(!Arc::ptr_eq(&First, &Second));
    }
}
