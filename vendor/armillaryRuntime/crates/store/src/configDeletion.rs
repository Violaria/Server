//! Deleting a configuration records the deletion at the revision it removed.
//! Stored revisions stay readable for snapshots and History; lists and latest
//! reads skip a name whose newest revision is deleted, and publishing the name
//! again continues its revisions.
use super::*;
use armillaryCore::gateway::{kinds, targetReference};
use std::collections::BTreeSet;

/// Kinds whose configurations can be deleted.
const DELETABLE: &[&str] = &[
    "recipeFamilies",
    "recipes",
    "bindings",
    "capabilityBindings",
    "instances",
    kinds::ROUTES,
    kinds::POLICIES,
];

/// SQL condition, over a `configs` row aliased `c`, that holds when the newest
/// revision of its configuration is deleted.
pub(super) const DELETED: &str =
    "EXISTS(SELECT 1 FROM configDeletions d WHERE d.kind=c.kind AND d.id=c.id
    AND d.revision=(SELECT MAX(revision) FROM configs WHERE kind=c.kind AND id=c.id))";

fn nowMs() -> Result<i64> {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(database)?
            .as_millis(),
    )
    .map_err(database)
}

/// The newest stored revision of a configuration, whether or not it is deleted.
async fn newest(tx: &mut SqliteConnection, kind: &str, id: &str) -> Result<Option<i64>> {
    sqlx::query_scalar("SELECT MAX(revision) FROM configs WHERE kind=? AND id=?")
        .bind(kind)
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(database)
}

/// Whether the newest revision of a configuration is deleted.
pub(super) async fn deleted(tx: &mut SqliteConnection, kind: &str, id: &str) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM configDeletions WHERE kind=? AND id=?
            AND revision=(SELECT MAX(revision) FROM configs WHERE kind=? AND id=?))",
    )
    .bind(kind)
    .bind(id)
    .bind(kind)
    .bind(id)
    .fetch_one(&mut *tx)
    .await
    .map_err(database)
}

async fn record(
    tx: &mut SqliteConnection,
    removed: &DeletedConfig,
    actor: Option<&str>,
    at: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO configDeletions(kind,id,revision,deletedAtUnixMs,actor) VALUES(?,?,?,?,?)",
    )
    .bind(&removed.kind)
    .bind(&removed.id)
    .bind(i64::try_from(removed.revision).map_err(database)?)
    .bind(at)
    .bind(actor)
    .execute(&mut *tx)
    .await
    .map_err(database)?;
    Ok(())
}

fn inUse(references: Vec<(String, String)>) -> Fault {
    Fault::new("config.inUse", "Other configurations still name it").param(
        "references",
        references
            .into_iter()
            .map(|(kind, id)| json!({"kind": kind, "id": id}))
            .collect::<Vec<_>>(),
    )
}

/// The ways grants and trigger definitions may spell the recipes `names`: a
/// family root is also reachable as `Family@root`.
fn spellings(names: &BTreeSet<String>) -> BTreeSet<String> {
    names
        .iter()
        .flat_map(|name| {
            let root = (!name.contains('@')).then(|| format!("{name}@root"));
            std::iter::once(name.clone()).chain(root)
        })
        .collect()
}

/// Refuses while a current trigger definition names one of the recipes.
async fn checkTriggers(tx: &mut SqliteConnection, names: &BTreeSet<String>) -> Result<()> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT d.triggerId,d.body FROM triggers t
            JOIN triggerDefinitions d ON d.triggerId=t.id AND d.revision=t.revision
            WHERE t.state!='deleted' ORDER BY d.triggerId",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(database)?;
    let names = spellings(names);
    let mut references = Vec::new();
    for (trigger, body) in rows {
        let body: Value = decode(&body)?;
        if body["recipe"]["id"]
            .as_str()
            .is_some_and(|recipe| names.contains(recipe))
        {
            references.push(("triggers".to_owned(), trigger));
        }
    }
    if references.is_empty() {
        Ok(())
    } else {
        Err(inUse(references))
    }
}

/// Recipe grants of principals and keys no longer list deleted recipes.
async fn dropGrants(tx: &mut SqliteConnection, names: &BTreeSet<String>) -> Result<()> {
    let names = spellings(names);
    for (table, column) in [("principals", "id"), ("principalKeys", "keyId")] {
        let rows: Vec<(String, String)> =
            sqlx::query_as(&format!("SELECT {column},access FROM {table}"))
                .fetch_all(&mut *tx)
                .await
                .map_err(database)?;
        for (key, access) in rows {
            let mut access: Value = decode(&access)?;
            let Some(ids) = access["grants"]["recipes"]["ids"].as_array_mut() else {
                continue;
            };
            let before = ids.len();
            ids.retain(|id| id.as_str().is_none_or(|id| !names.contains(id)));
            if ids.len() != before {
                sqlx::query(&format!("UPDATE {table} SET access=? WHERE {column}=?"))
                    .bind(encode(&access)?)
                    .bind(key)
                    .execute(&mut *tx)
                    .await
                    .map_err(database)?;
            }
        }
    }
    Ok(())
}

/// Records the deletion of recipes that are not deleted yet, after checking
/// that no current trigger names them, and removes them from grants.
pub(super) async fn retireRecipes(
    tx: &mut SqliteConnection,
    names: &BTreeSet<String>,
    actor: Option<&str>,
    at: Option<i64>,
) -> Result<Vec<DeletedConfig>> {
    let mut removed = Vec::new();
    for name in names {
        if let Some(revision) = newest(tx, "recipes", name).await?
            && !deleted(tx, "recipes", name).await?
        {
            removed.push(DeletedConfig {
                kind: "recipes".into(),
                id: name.clone(),
                revision: u64::try_from(revision).map_err(database)?,
            });
        }
    }
    if removed.is_empty() {
        return Ok(removed);
    }
    let retired = removed.iter().map(|item| item.id.clone()).collect();
    checkTriggers(tx, &retired).await?;
    let at = match at {
        Some(at) => at,
        None => nowMs()?,
    };
    for item in &removed {
        record(tx, item, actor, at).await?;
    }
    dropGrants(tx, &retired).await?;
    Ok(removed)
}

/// Refuses while the newest revision of a configuration, or a current gateway
/// Route, names configuration `id` of `kind`.
async fn checkReferences(tx: &mut SqliteConnection, kind: &str, id: &str) -> Result<()> {
    let mut references = Vec::new();
    for referring in armillaryCore::configuration::referringKinds(kind) {
        // Members of a family that no longer list them are not current.
        let query = format!(
            "SELECT c.id,c.body FROM configs c LEFT JOIN recipeMembers m ON c.kind='recipes' AND m.id=c.id
                WHERE c.kind=? AND COALESCE(m.active,1)=1 AND NOT {DELETED}
                    AND c.revision=(SELECT MAX(revision) FROM configs WHERE kind=c.kind AND id=c.id)
                ORDER BY c.id"
        );
        let rows: Vec<(String, String)> = sqlx::query_as(&query)
            .bind(referring)
            .fetch_all(&mut *tx)
            .await
            .map_err(database)?;
        for (other, body) in rows {
            if referring == kind && other == id {
                continue;
            }
            if armillaryCore::configuration::names(referring, &decode(&body)?, kind, id) {
                references.push((referring.to_owned(), other));
            }
        }
    }
    let routes: Vec<(String, String)> = sqlx::query_as(
        "SELECT h.id,v.body FROM gatewayConfigHeads h JOIN gatewayConfigVersions v USING(kind,id,revision)
            WHERE h.kind=? ORDER BY h.id",
    )
    .bind(kinds::ROUTES)
    .fetch_all(&mut *tx)
    .await
    .map_err(database)?;
    for (route, body) in routes {
        let GatewayConfiguration::Routes(entry) = decode(&body)? else {
            continue;
        };
        // A route names its policy and its candidates.
        if (kind == kinds::POLICIES && entry.value.policy.id == id)
            || entry.value.candidates.iter().any(|candidate| {
                let (named, reference) = targetReference(&candidate.target);
                named == kind && reference.id == id
            })
        {
            references.push((kinds::ROUTES.to_owned(), route));
        }
    }
    if references.is_empty() {
        Ok(())
    } else {
        Err(inUse(references))
    }
}

/// Withdraws the current instance policy and prices of a deleted instance from
/// the gateway configuration; their revisions stay readable.
async fn retireGatewayConfigs(
    tx: &mut SqliteConnection,
    instance: &str,
    actor: Option<&str>,
    at: i64,
) -> Result<Vec<DeletedConfig>> {
    let rows: Vec<(String, String, i64, String)> = sqlx::query_as(
        "SELECT h.kind,h.id,h.revision,v.body FROM gatewayConfigHeads h
            JOIN gatewayConfigVersions v USING(kind,id,revision)
            WHERE h.kind IN (?,?) ORDER BY h.kind,h.id",
    )
    .bind(kinds::INSTANCE_POLICIES)
    .bind(kinds::PRICES)
    .fetch_all(&mut *tx)
    .await
    .map_err(database)?;
    let mut removed = Vec::new();
    for (kind, id, revision, body) in rows {
        let owner = match decode(&body)? {
            GatewayConfiguration::InstancePolicies(entry) => entry.value.instance.id,
            GatewayConfiguration::Prices(entry) => entry.value.instance.id,
            _ => continue,
        };
        if owner != instance {
            continue;
        }
        sqlx::query("DELETE FROM gatewayConfigHeads WHERE kind=? AND id=?")
            .bind(&kind)
            .bind(&id)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
        // The policy's hold on its instance revision ends with it, so the
        // name can serve a re-created instance.
        if kind == kinds::INSTANCE_POLICIES {
            sqlx::query("DELETE FROM gatewayInstances WHERE configId=?")
                .bind(&id)
                .execute(&mut *tx)
                .await
                .map_err(database)?;
        }
        let item = DeletedConfig {
            kind,
            id,
            revision: u64::try_from(revision).map_err(database)?,
        };
        record(tx, &item, actor, at).await?;
        removed.push(item);
    }
    Ok(removed)
}

/// The revision a gateway configuration had when it was withdrawn, if its
/// head was removed by a deletion.
pub(super) async fn retiredGatewayRevision(
    tx: &mut SqliteConnection,
    kind: &str,
    id: &str,
) -> Result<Option<i64>> {
    sqlx::query_scalar("SELECT MAX(revision) FROM configDeletions WHERE kind=? AND id=?")
        .bind(kind)
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(database)
}

/// Withdraws gateway route or policy `id` at revision `expected`: its head
/// and a route's names go, its revisions stay readable.
async fn deleteGatewayHead(
    tx: &mut SqliteConnection,
    kind: &str,
    id: &str,
    expected: u64,
    actor: Option<&str>,
    at: i64,
) -> Result<DeletedConfig> {
    let current: Option<i64> =
        sqlx::query_scalar("SELECT revision FROM gatewayConfigHeads WHERE kind=? AND id=?")
            .bind(kind)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(database)?;
    let Some(current) = current else {
        return Err(Fault::new("config.missing", "Configuration does not exist")
            .param("kind", kind)
            .param("id", id));
    };
    let current = u64::try_from(current).map_err(database)?;
    if current != expected {
        return Err(
            Fault::new("config.revisionConflict", "Configuration has changed")
                .param("currentRevision", current),
        );
    }
    checkReferences(tx, kind, id).await?;
    sqlx::query("DELETE FROM gatewayConfigHeads WHERE kind=? AND id=?")
        .bind(kind)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    if kind == kinds::ROUTES {
        sqlx::query("DELETE FROM gatewayRouteNames WHERE routeId=?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
    }
    let removed = DeletedConfig {
        kind: kind.into(),
        id: id.into(),
        revision: current,
    };
    record(tx, &removed, actor, at).await?;
    Ok(removed)
}

impl Store {
    /// Deletes configuration `id` of `kind` at its current revision. A recipe
    /// family takes its member recipes with it, an instance its instance
    /// policy and prices.
    pub async fn deleteConfig(
        &self,
        kind: &str,
        id: &str,
        expected: u64,
        actor: Option<&str>,
    ) -> Result<ConfigDeletion> {
        if !DELETABLE.contains(&kind) {
            return Err(Fault::new(
                "config.kind",
                "Configurations of this kind cannot be deleted",
            )
            .param("kind", kind));
        }
        let at = nowMs()?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let tx: &mut SqliteConnection = &mut transaction;
        if kind == kinds::ROUTES || kind == kinds::POLICIES {
            let removed = deleteGatewayHead(tx, kind, id, expected, actor, at).await?;
            transaction.commit().await.map_err(database)?;
            return Ok(ConfigDeletion {
                kind: kind.into(),
                id: id.into(),
                revision: removed.revision,
                deleted: vec![removed],
            });
        }
        let current = match newest(tx, kind, id).await? {
            Some(revision) if !deleted(tx, kind, id).await? => {
                u64::try_from(revision).map_err(database)?
            }
            _ => {
                return Err(Fault::new("config.missing", "Configuration does not exist")
                    .param("kind", kind)
                    .param("id", id));
            }
        };
        if current != expected {
            return Err(
                Fault::new("config.revisionConflict", "Configuration has changed")
                    .param("currentRevision", current),
            );
        }
        let main = DeletedConfig {
            kind: kind.into(),
            id: id.into(),
            revision: current,
        };
        let mut removed = Vec::new();
        match kind {
            "recipes" => {
                let family: Option<String> =
                    sqlx::query_scalar("SELECT family FROM recipeMembers WHERE id=?")
                        .bind(id)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(database)?;
                if let Some(family) = family {
                    return Err(Fault::new(
                        "config.invalid",
                        "Delete or edit the owning recipe family",
                    )
                    .param("family", family));
                }
                removed =
                    retireRecipes(tx, &BTreeSet::from([id.to_owned()]), actor, Some(at)).await?;
            }
            "recipeFamilies" => {
                let members: BTreeSet<String> =
                    sqlx::query_scalar("SELECT id FROM recipeMembers WHERE family=? AND active=1")
                        .bind(id)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(database)?
                        .into_iter()
                        .collect();
                record(tx, &main, actor, at).await?;
                removed.push(main);
                removed.extend(retireRecipes(tx, &members, actor, Some(at)).await?);
                sqlx::query("UPDATE recipeMembers SET active=0 WHERE family=?")
                    .bind(id)
                    .execute(&mut *tx)
                    .await
                    .map_err(database)?;
            }
            _ => {
                checkReferences(tx, kind, id).await?;
                record(tx, &main, actor, at).await?;
                removed.push(main);
                if kind == "instances" {
                    removed.extend(retireGatewayConfigs(tx, id, actor, at).await?);
                }
            }
        }
        transaction.commit().await.map_err(database)?;
        Ok(ConfigDeletion {
            kind: kind.into(),
            id: id.into(),
            revision: current,
            deleted: removed,
        })
    }
}
