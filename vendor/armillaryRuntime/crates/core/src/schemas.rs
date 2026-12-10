//! Compiled JSON Schema validators shared by content digest.
use crate::stableJson;
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, PoisonError},
};

/// Session snapshots pin a bounded set of tool, node and workflow schemas; the
/// oldest compiled entry leaves when a new one would exceed this count.
const CAPACITY: usize = 256;

#[derive(Default)]
struct Compiled {
    entries: HashMap<String, Arc<jsonschema::Validator>>,
    order: VecDeque<String>,
}

/// Owned by whoever validates against pinned schemas: a workflow `Registry`,
/// a Host. Nothing is shared between owners.
#[derive(Default)]
pub struct SchemaCache {
    compiled: Mutex<Compiled>,
}

impl SchemaCache {
    /// A validator is a pure function of its schema, so equal canonical JSON
    /// shares one compilation. Callers apply their own admission rules before
    /// asking.
    pub fn compiled(
        &self,
        schema: &Value,
    ) -> std::result::Result<Arc<jsonschema::Validator>, String> {
        let key = crate::digest(&stableJson::toVec(schema).map_err(|error| error.to_string())?);
        if let Some(found) = self.lock().entries.get(&key) {
            return Ok(found.clone());
        }
        // Compile outside the lock: concurrent first uses may compile twice, never block.
        let validator =
            Arc::new(jsonschema::validator_for(schema).map_err(|error| error.to_string())?);
        let mut cache = self.lock();
        if let Some(found) = cache.entries.get(&key) {
            return Ok(found.clone());
        }
        if cache.order.len() == CAPACITY
            && let Some(oldest) = cache.order.pop_front()
        {
            cache.entries.remove(&oldest);
        }
        cache.order.push_back(key.clone());
        cache.entries.insert(key, validator.clone());
        Ok(validator)
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Compiled> {
        // The map is consistent between statements; a panicking holder leaves it usable.
        self.compiled.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn equalSchemasShareOneValidatorRegardlessOfKeyOrder() {
        let cache = SchemaCache::default();
        let first = cache
            .compiled(&json!({"type":"object","required":["a"]}))
            .unwrap();
        let second = cache
            .compiled(&serde_json::from_str(r#"{"required":["a"],"type":"object"}"#).unwrap())
            .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(!first.is_valid(&json!({})));
    }

    #[test]
    fn theCacheStaysBoundedAndEvictedSchemasStillValidate() {
        let cache = SchemaCache::default();
        let first = json!({"const":0});
        let original = cache.compiled(&first).unwrap();
        for index in 1..=CAPACITY {
            cache.compiled(&json!({"const":index})).unwrap();
        }
        assert_eq!(cache.lock().entries.len(), CAPACITY);
        assert_eq!(cache.lock().order.len(), CAPACITY);
        let again = cache.compiled(&first).unwrap();
        assert!(!Arc::ptr_eq(&original, &again));
        assert!(again.is_valid(&json!(0)));
    }

    #[test]
    fn anInvalidSchemaIsReportedAndNotRetained() {
        let cache = SchemaCache::default();
        assert!(cache.compiled(&json!({"type":"no-such-type"})).is_err());
        assert!(cache.lock().entries.is_empty());
    }

    #[test]
    fn ownersDoNotShareCompilations() {
        let schema = json!({"type":"string"});
        let first = SchemaCache::default().compiled(&schema).unwrap();
        let second = SchemaCache::default().compiled(&schema).unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
    }
}
