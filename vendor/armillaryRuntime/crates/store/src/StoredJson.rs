//! Rewrites of stored JSON that accompany a schema step. A rewrite walks
//! every text column that can hold JSON and changes the objects of one shape,
//! wherever they are nested, so frozen snapshots, configurations and records
//! decode under the new contract.
use super::*;
use sqlx::Row;

/// A stored-JSON change a schema step makes beside its script.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Rewrite {
    None,
    /// `ModelBinding.model` becomes `providerModel`; Recipe `runOverridePaths`
    /// and Run `modelOverrides` give way to controls; an artifact's
    /// `ownerSessionId` becomes its `owner`.
    ClientApi,
    /// Gateway policies no longer tell local instances from hosted ones.
    GatewayLocality,
}

impl Rewrite {
    /// Text that marks a value the rewrite may change, for a cheap prefilter.
    fn markers(self) -> &'static [&'static str] {
        match self {
            Rewrite::None => &[],
            Rewrite::ClientApi => &[
                "\"contextTokens\"",
                "\"runOverridePaths\"",
                "\"modelOverrides\"",
                "\"ownerSessionId\"",
            ],
            Rewrite::GatewayLocality => &["\"locality\":", "\"maximumLocality\":"],
        }
    }
    /// Changes one object in place; true when it changed.
    fn object(self, fields: &mut serde_json::Map<String, Value>) -> bool {
        match self {
            Rewrite::None => false,
            Rewrite::GatewayLocality => {
                let policy = fields.remove("maximumLocality").is_some();
                // An instance policy names its instance.
                let instance =
                    fields.contains_key("instance") && fields.remove("locality").is_some();
                policy || instance
            }
            Rewrite::ClientApi => {
                let mut changed = false;
                let binding = [
                    "instance",
                    "contextTokens",
                    "maxOutputTokens",
                    "capabilities",
                    "parameters",
                ]
                .iter()
                .all(|key| fields.contains_key(*key));
                if binding
                    && !fields.contains_key("providerModel")
                    && let Some(model) = fields.remove("model")
                {
                    fields.insert("providerModel".into(), model);
                    changed = true;
                }
                if fields.contains_key("profile") && fields.remove("runOverridePaths").is_some() {
                    changed = true;
                }
                if fields.remove("modelOverrides").is_some() {
                    changed = true;
                }
                if let Some(session) = fields.remove("ownerSessionId") {
                    fields.insert("owner".into(), json!({"kind": "session", "id": session}));
                    changed = true;
                }
                changed
            }
        }
    }
    fn walk(self, value: &mut Value) -> bool {
        match value {
            Value::Object(fields) => {
                let mut changed = self.object(fields);
                for item in fields.values_mut() {
                    changed |= self.walk(item);
                }
                changed
            }
            Value::Array(items) => items
                .iter_mut()
                .fold(false, |changed, item| self.walk(item) | changed),
            _ => false,
        }
    }

    /// Applies the rewrite to every table inside the migration transaction.
    pub(crate) async fn apply(self, transaction: &mut Transaction<'_, Sqlite>) -> sqlx::Result<()> {
        if self.markers().is_empty() {
            return Ok(());
        }
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )
        .fetch_all(&mut **transaction)
        .await?;
        for table in tables {
            let columns: Vec<(String, String)> = sqlx::query_as(&format!(
                "SELECT name,type FROM pragma_table_info('{table}')"
            ))
            .fetch_all(&mut **transaction)
            .await?;
            for (column, _) in columns
                .into_iter()
                .filter(|(_, kind)| kind.eq_ignore_ascii_case("TEXT"))
            {
                let filter = self
                    .markers()
                    .iter()
                    .map(|_| format!("instr(\"{column}\",?)>0"))
                    .collect::<Vec<_>>()
                    .join(" OR ");
                let statement = format!(
                    "SELECT rowid AS position,\"{column}\" AS value FROM \"{table}\" WHERE {filter}"
                );
                let mut select = sqlx::query(&statement);
                for marker in self.markers() {
                    select = select.bind(*marker);
                }
                let rows = select.fetch_all(&mut **transaction).await?;
                for row in rows {
                    let position: i64 = row.get("position");
                    let text: String = row.get("value");
                    // A text column also holds plain text; only JSON values change.
                    let Ok(mut value) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    if self.walk(&mut value) {
                        sqlx::query(&format!(
                            "UPDATE \"{table}\" SET \"{column}\"=? WHERE rowid=?"
                        ))
                        .bind(value.to_string())
                        .bind(position)
                        .execute(&mut **transaction)
                        .await?;
                    }
                }
            }
        }
        Ok(())
    }
}
