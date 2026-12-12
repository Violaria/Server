//! Schema step 39: a configuration reference names its configuration by ID
//! only. Stored Session snapshots move the revision each reference carried
//! into the snapshot's `ConfigurationRevisions`, where later Runs look it up.
use serde_json::{Map, Value};
use sqlx::{Row, SqliteConnection};

/// Where a Session snapshot embeds a configuration: the JSON pointer, with
/// `*` for every entry of a map or list, the configuration kind, and whether
/// it is a gateway configuration, whose references lie under its value.
const Embedded: &[(&str, &str, bool)] = &[
    ("/Recipe", "Recipes", false),
    ("/Binding", "Bindings", false),
    ("/CapabilityBindings/*/Binding", "CapabilityBindings", false),
    ("/ModelBindings/*/Binding", "Bindings", false),
    ("/AgentDefinitions/*/Definition", "Agents", false),
    ("/AgentDefinitions/*/Model/Binding", "Bindings", false),
    (
        "/AgentDefinitions/*/MemoryArchives/*",
        "MemoryArchives",
        false,
    ),
    ("/MemoryArchives/*", "MemoryArchives", false),
    ("/Research/Search/*/Recipe", "SearchRecipes", false),
    ("/Research/Search/*/Instance", "SearchInstances", false),
    ("/ModelSelectors/*/Model/Binding", "Bindings", false),
    ("/GatewayRoutes/*/Route", "Routes", true),
    (
        "/GatewayRoutes/*/Targets/*/Model/Binding",
        "Bindings",
        false,
    ),
    (
        "/GatewayRoutes/*/Targets/*/Capability/Binding",
        "CapabilityBindings",
        false,
    ),
    (
        "/GatewayRoutes/*/Targets/*/InstancePolicy",
        "InstancePolicies",
        true,
    ),
    ("/SummaryRoute/Route", "Routes", true),
    ("/SummaryRoute/Targets/*/Model/Binding", "Bindings", false),
    (
        "/SummaryRoute/Targets/*/Capability/Binding",
        "CapabilityBindings",
        false,
    ),
    (
        "/SummaryRoute/Targets/*/InstancePolicy",
        "InstancePolicies",
        true,
    ),
];

/// Columns that hold a Session snapshot, and the JSON path of the snapshot in
/// the column's document.
const Columns: &[(&str, &str, &str)] = &[
    ("Sessions", "Snapshot", "$"),
    ("Runs", "Snapshot", "$"),
    ("Checkpoints", "Snapshot", "$"),
    ("RunApprovalTurns", "Snapshot", "$"),
    ("AgentApprovalTurns", "Snapshot", "$"),
    ("Agents", "Snapshot", "$"),
    ("MemoryPrivateBindings", "Snapshot", "$"),
    ("GatewayOperationRequests", "Body", "$.Snapshot"),
];

/// Pointers to every value `Pattern` matches in `Value`.
fn Expand(Value: &Value, Pattern: &str) -> Vec<String> {
    let mut Found = vec![String::new()];
    for Token in Pattern.trim_start_matches('/').split('/') {
        let mut Next = Vec::new();
        for Pointer in Found {
            let Some(At) = Value.pointer(&Pointer) else {
                continue;
            };
            match (Token, At) {
                ("*", Value::Object(Entries)) => {
                    Next.extend(Entries.keys().map(|Key| {
                        format!("{Pointer}/{}", Key.replace('~', "~0").replace('/', "~1"))
                    }))
                }
                ("*", Value::Array(Items)) => {
                    Next.extend((0..Items.len()).map(|Index| format!("{Pointer}/{Index}")))
                }
                ("*", _) => {}
                (Token, _) => Next.push(format!("{Pointer}/{Token}")),
            }
        }
        Found = Next;
    }
    Found
        .into_iter()
        .filter(|Pointer| Value.pointer(Pointer).is_some_and(Value::is_object))
        .collect()
}

/// Every configuration reference the snapshot embeds: its pointer in the
/// snapshot and the kind it names.
fn Sites(Snapshot: &Value) -> Vec<(String, &'static str)> {
    let mut Sites = Vec::new();
    for (Pattern, Kind, Gateway) in Embedded {
        for Pointer in Expand(Snapshot, Pattern) {
            let Some(Body) = Snapshot.pointer(&Pointer).cloned() else {
                continue;
            };
            let Found = if *Gateway {
                let Document = serde_json::json!({ "Value": Body });
                ArmillaryServerPorts::Configuration::ReferenceSites(Kind, &Document)
                    .into_iter()
                    .filter_map(|(Site, Named)| {
                        Site.strip_prefix("/Value")
                            .map(|Site| (Site.to_owned(), Named))
                    })
                    .collect()
            } else {
                ArmillaryServerPorts::Configuration::ReferenceSites(Kind, &Body)
            };
            Sites.extend(
                Found
                    .into_iter()
                    .map(|(Site, Named)| (format!("{Pointer}{Site}"), Named)),
            );
        }
    }
    Sites
}

/// Removes the revision from every configuration reference in `Snapshot`,
/// recording it in `ConfigurationRevisions` when the table lacks the ID.
/// A reference naming another revision than the table is refused, or with
/// `KeepRecorded` yields to the table, which later Runs of the Session use.
/// Returns whether the snapshot changed, or why it cannot be rewritten.
pub fn Rewrite(Snapshot: &mut Value, KeepRecorded: bool) -> std::result::Result<bool, String> {
    let mut Changed = false;
    for (Pointer, Named) in Sites(Snapshot) {
        let Some(Reference) = Snapshot.pointer(&Pointer) else {
            continue;
        };
        let Some(Revision) = Reference.get("Revision") else {
            continue;
        };
        let Revision = Revision
            .as_u64()
            .filter(|Revision| *Revision >= 1)
            .ok_or_else(|| format!("{Pointer}: the revision is not a positive integer"))?;
        let Id = Reference["Id"]
            .as_str()
            .ok_or_else(|| format!("{Pointer}: the reference has no ID"))?
            .to_owned();
        let Table = Snapshot
            .as_object_mut()
            .ok_or("The snapshot is not an object")?
            .entry("ConfigurationRevisions")
            .or_insert_with(|| Value::Object(Map::new()));
        if Table.is_null() {
            *Table = Value::Object(Map::new());
        }
        let Recorded = Table
            .as_object_mut()
            .ok_or("ConfigurationRevisions is not an object")?
            .entry(Named)
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .ok_or_else(|| format!("ConfigurationRevisions/{Named} is not an object"))?
            .entry(Id.clone())
            .or_insert(Value::from(Revision));
        if Recorded.as_u64() != Some(Revision) && !KeepRecorded {
            return Err(format!(
                "{Pointer}: {Named} {Id} revision {Revision} differs from the recorded {Recorded}"
            ));
        }
        if let Some(Value::Object(Reference)) = Snapshot.pointer_mut(&Pointer) {
            Reference.remove("Revision");
            Changed = true;
        }
    }
    ArmillaryProtocol::ValidateDocument("SessionSnapshot", Snapshot)?;
    Ok(Changed)
}

/// Rewrites every stored Session snapshot and the recipe reference of every
/// trigger definition. A snapshot that cannot be rewritten stays as stored;
/// the step reports how many there were.
pub(crate) async fn Migrate(
    Connection: &mut SqliteConnection,
    Step: i64,
    KeepRecorded: bool,
) -> sqlx::Result<()> {
    let mut Failed = Vec::new();
    for (Table, Column, Path) in Columns {
        let Rows = sqlx::query(&format!(
            "SELECT rowid AS Row, json_extract({Column}, '{Path}') AS Snapshot FROM {Table} \
             WHERE json_type({Column}, '{Path}') = 'object'"
        ))
        .fetch_all(&mut *Connection)
        .await?;
        for Row in Rows {
            let Key: i64 = Row.get("Row");
            let Text: String = Row.get("Snapshot");
            let Outcome = serde_json::from_str::<Value>(&Text)
                .map_err(|Error| Error.to_string())
                .and_then(|mut Snapshot| {
                    Rewrite(&mut Snapshot, KeepRecorded).map(|Changed| (Changed, Snapshot))
                });
            match Outcome {
                Ok((true, Snapshot)) => {
                    sqlx::query(&format!(
                        "UPDATE {Table} SET {Column} = json_set({Column}, '{Path}', json(?)) \
                         WHERE rowid = ?"
                    ))
                    .bind(serde_json::to_string(&Snapshot).map_err(sqlx::Error::decode)?)
                    .bind(Key)
                    .execute(&mut *Connection)
                    .await?;
                }
                Ok((false, _)) => {}
                Err(Reason) => Failed.push(format!("{Table} row {Key}: {Reason}")),
            }
        }
    }
    sqlx::query(
        "UPDATE TriggerDefinitions SET Body = json_remove(Body, '$.Recipe.Revision') \
         WHERE json_type(Body, '$.Recipe.Revision') IS NOT NULL",
    )
    .execute(&mut *Connection)
    .await?;
    if !Failed.is_empty() {
        eprintln!(
            "Schema step {Step}: {} stored snapshots could not be rewritten",
            Failed.len()
        );
        for Reason in &Failed {
            eprintln!("Schema step {Step}: {Reason}");
        }
    }
    Ok(())
}
