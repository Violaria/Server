//! A family is edited as one document. Exact effective recipes remain available
//! to every consumer that already holds a frozen revision.
use super::ConfigurationRemoval::DELETED;
use super::*;
use std::collections::BTreeSet;

// A literal recipe from an older database keeps ownership of its name.
const ROOT_NAMES: &str = "SELECT m.Id FROM RecipeMembers m
    WHERE m.Id=m.Family AND m.Active=1 AND NOT EXISTS(
        SELECT 1 FROM Configs c WHERE c.Kind='recipes' AND c.Id=m.Id || '@root')";

fn invalid(message: &str) -> Fault {
    Fault::new("config.invalid", message)
}

fn merge(value: &mut Value, patch: &Value) {
    let Some(fields) = patch.as_object() else {
        *value = patch.clone();
        return;
    };
    if !value.is_object() {
        *value = json!({});
    }
    let object = value.as_object_mut().expect("object");
    for (key, field) in fields {
        if field.is_null() {
            object.remove(key);
        } else {
            merge(object.entry(key).or_insert(Value::Null), field);
        }
    }
}

pub fn familyRecipes(body: &Value) -> Result<BTreeMap<String, Value>> {
    ValidateDocument("RecipeFamily", body).map_err(|e| invalid(&e.to_string()))?;
    let family = body["id"].as_str().expect("validated");
    if matches!(family, "." | "..") {
        return Err(invalid("Invalid recipe family name"));
    }
    let mut result = BTreeMap::from([(family.to_owned(), body["root"].clone())]);
    for (branch, overrides) in body["branches"].as_object().expect("validated") {
        if overrides.get("id").is_some() || overrides.get("revision").is_some() {
            return Err(invalid("Branch overrides cannot set storage identity"));
        }
        let mut effective = body["root"].clone();
        // A complete prompt choice replaces the root choice. A language-only
        // patch inherits the exact prompt ID and revision.
        if let Some(slots) = overrides["prompts"].as_object() {
            for (name, choice) in slots {
                let replaces = choice["mode"] == "none" || choice["reference"].get("id").is_some();
                if replaces
                    && let Some(slot) = effective["prompts"]
                        .get_mut(name)
                        .and_then(Value::as_object_mut)
                {
                    slot.remove("reference");
                }
            }
        }
        merge(&mut effective, overrides);
        // A branch names its primary model one way; the root's other way gives way.
        for (named, other) in [
            ("modelRoute", "modelBinding"),
            ("modelBinding", "modelRoute"),
        ] {
            if overrides.get(named).is_some_and(|value| !value.is_null()) {
                effective.as_object_mut().expect("object").remove(other);
            }
        }
        result.insert(format!("{family}@{branch}"), effective);
    }
    for (id, recipe) in &mut result {
        if id.len() > crate::Limits::CONFIGURATION_ID_BYTES {
            return Err(invalid("Recipe name exceeds the configuration ID limit"));
        }
        recipe["id"] = json!(id);
        recipe["revision"] = json!(1);
        if recipe.get("modelRoute").is_some() == recipe.get("modelBinding").is_some() {
            return Err(invalid("A recipe names either modelRoute or modelBinding")
                .param("recipe", id.clone()));
        }
        ValidateDocument("AgentRecipe", recipe)
            .map_err(|e| invalid(&e.to_string()).param("recipe", id.clone()))?;
    }
    Ok(result)
}

fn legacyBranches(body: &Value) -> Option<&serde_json::Map<String, Value>> {
    body.get("legacyBranches")
        .and_then(Value::as_object)
        .filter(|map| !map.is_empty())
}

async fn checkRootName(
    tx: &mut SqliteConnection,
    family: &str,
    body: &Value,
    expected: u64,
) -> Result<()> {
    if expected == 0 {
        let occupied: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Configs WHERE Kind='recipes' AND Id=?)",
        )
        .bind(format!("{family}@root"))
        .fetch_one(&mut *tx)
        .await
        .map_err(database)?;
        if occupied {
            return Err(invalid("The explicit root name is already in use"));
        }
    }
    if body["branches"].get("root").is_some() {
        let existing: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM RecipeMembers WHERE Family=? AND Id=? AND Active=1)",
        )
        .bind(family)
        .bind(format!("{family}@root"))
        .fetch_one(&mut *tx)
        .await
        .map_err(database)?;
        if !existing {
            return Err(invalid(
                "The branch name root is reserved for the family root",
            ));
        }
    }
    Ok(())
}

pub(super) async fn publish(tx: &mut SqliteConnection, body: &Value, expected: u64) -> Result<()> {
    let recipes = familyRecipes(body)?;
    let family = body["id"].as_str().expect("validated");
    let mappings = legacyBranches(body);
    checkRootName(tx, family, body, expected).await?;
    if expected > 0 {
        let old: String = sqlx::query_scalar(
            "SELECT Body FROM Configs WHERE Kind='recipeFamilies' AND Id=? AND Revision=?",
        )
        .bind(family)
        .bind(expected as i64)
        .fetch_one(&mut *tx)
        .await
        .map_err(database)?;
        let prior: Value = decode(&old)?;
        if legacyBranches(&prior) != mappings {
            return Err(invalid("Legacy assignments belong to the original import"));
        }
    }
    let previous: BTreeSet<String> =
        sqlx::query_scalar("SELECT Id FROM RecipeMembers WHERE Family=? AND Active=1")
            .bind(family)
            .fetch_all(&mut *tx)
            .await
            .map_err(database)?
            .into_iter()
            .collect();
    sqlx::query("UPDATE RecipeMembers SET Active=0 WHERE Family=?")
        .bind(family)
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    // Branches the publication drops are deleted like the family's members.
    let dropped = previous
        .iter()
        .filter(|id| !recipes.contains_key(*id))
        .cloned()
        .collect();
    ConfigurationRemoval::retireRecipes(tx, &dropped, None, None).await?;
    for (id, mut recipe) in recipes {
        let prior: Option<String> = sqlx::query_scalar(
            "SELECT Body FROM Configs WHERE Kind='recipes' AND Id=? ORDER BY Revision DESC LIMIT 1",
        )
        .bind(&id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?;
        let owner: Option<String> =
            sqlx::query_scalar("SELECT Family FROM RecipeMembers WHERE Id=?")
                .bind(&id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(database)?;
        let retired = ConfigurationRemoval::deleted(tx, "recipes", &id).await?;
        if owner.as_deref().is_some_and(|owner| owner != family)
            || (id != family && prior.is_some() && owner.is_none() && !retired)
        {
            return Err(
                invalid("An existing recipe already uses this branch name").param("recipe", id)
            );
        }
        sqlx::query("INSERT INTO RecipeMembers(Id,Family,Active) VALUES(?,?,1) ON CONFLICT(Id) DO UPDATE SET Active=1")
            .bind(&id).bind(family).execute(&mut *tx).await.map_err(database)?;
        if let Some(prior) = prior {
            let prior: Value = decode(&prior)?;
            recipe["revision"] = prior["revision"].clone();
            // A deleted member comes back as a new revision.
            if owner.is_some() && recipe == prior && !retired {
                continue;
            }
            recipe["revision"] = json!(
                prior["revision"]
                    .as_i64()
                    .and_then(|rev| rev.checked_add(1))
                    .ok_or_else(|| invalid("Revision overflow"))?
            );
        }
        sqlx::query("INSERT INTO Configs(Kind,Id,Revision,Body) VALUES('recipes',?,?,?)")
            .bind(&id)
            .bind(recipe["revision"].as_i64())
            .bind(encode(&recipe)?)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
    }
    if expected == 0 {
        let latest: i64 =
            sqlx::query_scalar("SELECT MAX(Revision) FROM Configs WHERE Kind='recipes' AND Id=?")
                .bind(family)
                .fetch_one(&mut *tx)
                .await
                .map_err(database)?;
        if mappings.map_or(0, |map| map.len() as i64) != latest - 1 {
            return Err(invalid(
                "Choose a branch or the root for each existing revision",
            ));
        }
        for (rev, target) in mappings.into_iter().flatten() {
            let rev: i64 = rev
                .parse()
                .map_err(|_| invalid("Invalid legacy revision"))?;
            let target = target.as_str().expect("validated");
            let id = if target.is_empty() || target == "root" {
                family.to_owned()
            } else {
                if body["branches"].get(target).is_none() {
                    return Err(invalid("Unknown legacy branch destination"));
                }
                format!("{family}@{target}")
            };
            if rev >= latest {
                return Err(invalid("Legacy revision did not exist before import"));
            }
            sqlx::query("INSERT INTO RecipeLegacyBranches(Family,Revision,Member) VALUES(?,?,?)")
                .bind(family)
                .bind(rev)
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(database)?;
        }
    }
    Ok(())
}

impl Store {
    pub async fn familyHead(&self, reference: &VersionRef) -> Result<Option<VersionRef>> {
        let row = sqlx::query("SELECT m.Id,m.Active,(SELECT MAX(Revision) FROM Configs WHERE Kind='recipes' AND Id=m.Id) AS Revision FROM RecipeMembers m WHERE m.Id=COALESCE((SELECT Member FROM RecipeLegacyBranches WHERE Family=? AND Revision=?),?)")
            .bind(&reference.id).bind(i64::try_from(reference.revision).map_err(database)?).bind(&reference.id)
            .fetch_optional(&self.pool).await.map_err(database)?;
        row.map(|row| {
            // A removed or deleted member has no head: a Session keeps the
            // revision it last resolved.
            if !row.get::<bool, _>("Active") {
                return Ok(None);
            }
            Ok(Some(VersionRef {
                id: row.get("Id"),
                revision: row.get::<i64, _>("Revision") as u64,
            }))
        })
        .transpose()
        .map(Option::flatten)
    }

    /// Resolve a public recipe name without changing the stored grant or snapshot identity.
    pub async fn recipeNames<'a>(&self, name: &'a str) -> Result<(&'a str, String)> {
        let family = match name.split_once('@') {
            None => name,
            Some((family, "root")) => family,
            Some(_) => return Ok((name, name.to_owned())),
        };
        let query = format!("SELECT EXISTS(SELECT 1 FROM ({ROOT_NAMES}) WHERE Id=?)");
        let root: bool = sqlx::query_scalar(&query)
            .bind(family)
            .fetch_one(&self.pool)
            .await
            .map_err(database)?;
        if root {
            return Ok((family, format!("{family}@root")));
        }
        Ok((name, name.to_owned()))
    }

    pub async fn recipeHeads(&self) -> Result<Vec<(String, AgentRecipe)>> {
        let query = format!("SELECT CASE WHEN r.Id IS NULL THEN c.Id ELSE c.Id || '@root' END AS Name, c.Body
            FROM Configs c LEFT JOIN RecipeMembers m ON m.Id=c.Id LEFT JOIN ({ROOT_NAMES}) r ON r.Id=c.Id
            WHERE c.Kind='recipes' AND COALESCE(m.Active,1)=1 AND NOT {DELETED}
                AND c.Revision=(SELECT MAX(Revision) FROM Configs WHERE Kind='recipes' AND Id=c.Id)
            ORDER BY c.Id");
        let rows = sqlx::query(&query)
            .fetch_all(&self.pool)
            .await
            .map_err(database)?;
        rows.iter()
            .map(|row| Ok((row.get("Name"), decode(row.get("Body"))?)))
            .collect()
    }
}

fn taken() -> Fault {
    Fault::new(
        "config.nameConflict",
        "Another recipe already uses this name",
    )
}

/// Maps the members of a family to their names after a rename.
#[derive(Debug, Clone)]
pub struct RecipeRenaming {
    pub family: String,
    pub branch: Option<String>,
    pub name: String,
}

impl RecipeRenaming {
    /// The new name of a recipe, or None when the rename leaves it alone.
    pub fn apply(&self, recipe: &str) -> Option<String> {
        let (family, member) = match recipe.split_once('@') {
            Some((family, member)) => (family, Some(member)),
            None => (recipe, None),
        };
        if family != self.family {
            return None;
        }
        match (&self.branch, member) {
            (None, None) => Some(self.name.clone()),
            (None, Some(member)) => Some(format!("{}@{member}", self.name)),
            (Some(branch), Some(member)) if member == branch => {
                Some(format!("{family}@{}", self.name))
            }
            _ => None,
        }
    }
}

async fn exists(tx: &mut SqliteConnection, query: &str, values: &[&str]) -> Result<bool> {
    let mut statement = sqlx::query_scalar(query);
    for value in values {
        statement = statement.bind(*value);
    }
    statement.fetch_one(&mut *tx).await.map_err(database)
}

async fn renameMember(tx: &mut SqliteConnection, old: &str, new: &str) -> Result<()> {
    let rows: Vec<(i64, String)> =
        sqlx::query_as("SELECT Revision,Body FROM Configs WHERE Kind='recipes' AND Id=?")
            .bind(old)
            .fetch_all(&mut *tx)
            .await
            .map_err(database)?;
    for (revision, body) in rows {
        let mut body: Value = decode(&body)?;
        body["id"] = json!(new);
        sqlx::query("UPDATE Configs SET Id=?,Body=? WHERE Kind='recipes' AND Id=? AND Revision=?")
            .bind(new)
            .bind(encode(&body)?)
            .bind(old)
            .bind(revision)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
    }
    sqlx::query("INSERT INTO RecipeMembers(Id,Family,Active) SELECT ?,Family,Active FROM RecipeMembers WHERE Id=?")
        .bind(new).bind(old).execute(&mut *tx).await.map_err(database)?;
    sqlx::query("UPDATE RecipeLegacyBranches SET Member=? WHERE Member=?")
        .bind(new)
        .bind(old)
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    sqlx::query("DELETE FROM RecipeMembers WHERE Id=?")
        .bind(old)
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    Ok(())
}

fn renameIds(ids: &mut Value, renaming: &RecipeRenaming) -> bool {
    let mut changed = false;
    for id in ids.as_array_mut().into_iter().flatten() {
        if let Some(new) = id.as_str().and_then(|old| renaming.apply(old)) {
            *id = json!(new);
            changed = true;
        }
    }
    changed
}

/// Recipe grants of principals and keys follow the rename.
async fn renameGrants(tx: &mut SqliteConnection, renaming: &RecipeRenaming) -> Result<()> {
    for (table, column) in [("principals", "id"), ("principalKeys", "keyId")] {
        let rows: Vec<(String, String)> =
            sqlx::query_as(&format!("SELECT {column},Access FROM {table}"))
                .fetch_all(&mut *tx)
                .await
                .map_err(database)?;
        for (key, access) in rows {
            let mut access: Value = decode(&access)?;
            if renameIds(&mut access["grants"]["recipes"]["ids"], renaming) {
                sqlx::query(&format!("UPDATE {table} SET Access=? WHERE {column}=?"))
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

/// Trigger definitions name their recipe; every stored revision follows the rename.
async fn renameTriggers(tx: &mut SqliteConnection, renaming: &RecipeRenaming) -> Result<()> {
    let rows: Vec<(String, i64, String)> =
        sqlx::query_as("SELECT TriggerId,Revision,Body FROM TriggerDefinitions")
            .fetch_all(&mut *tx)
            .await
            .map_err(database)?;
    for (trigger, revision, body) in rows {
        let mut body: Value = decode(&body)?;
        let Some(new) = body["recipe"]["id"]
            .as_str()
            .and_then(|old| renaming.apply(old))
        else {
            continue;
        };
        body["recipe"]["id"] = json!(new);
        sqlx::query("UPDATE TriggerDefinitions SET Body=? WHERE TriggerId=? AND Revision=?")
            .bind(encode(&body)?)
            .bind(trigger)
            .bind(revision)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
    }
    Ok(())
}

async fn familyBodies(tx: &mut SqliteConnection, family: &str) -> Result<Vec<(i64, Value)>> {
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT Revision,Body FROM Configs WHERE Kind='recipeFamilies' AND Id=? ORDER BY Revision",
    )
    .bind(family)
    .fetch_all(&mut *tx)
    .await
    .map_err(database)?;
    rows.into_iter()
        .map(|(revision, body)| Ok((revision, decode(&body)?)))
        .collect()
}

async fn storeFamilyBody(
    tx: &mut SqliteConnection,
    family: &str,
    revision: i64,
    body: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE Configs SET Id=?,Body=? WHERE Kind='recipeFamilies' AND Id=? AND Revision=?",
    )
    .bind(body["id"].as_str())
    .bind(encode(body)?)
    .bind(family)
    .bind(revision)
    .execute(&mut *tx)
    .await
    .map_err(database)?;
    Ok(())
}

impl Store {
    /// Rename a family, or one of its branches, with the revision history of every
    /// renamed recipe. Returns the family's newest revision.
    pub async fn renameRecipe(&self, renaming: &RecipeRenaming, expected: u64) -> Result<Value> {
        let family = renaming.family.as_str();
        let name = renaming.name.as_str();
        for text in [Some(family), renaming.branch.as_deref(), Some(name)]
            .into_iter()
            .flatten()
        {
            if text.is_empty()
                || text.len() > 128
                || text
                    .chars()
                    .any(|c| matches!(c, '@' | '/') || c.is_whitespace() || c.is_control())
            {
                return Err(invalid("Invalid recipe name"));
            }
        }
        if name == "root" || renaming.branch.as_deref() == Some("root") {
            return Err(invalid(
                "The branch name root is reserved for the family root",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let tx: &mut SqliteConnection = &mut transaction;
        let bodies = familyBodies(tx, family).await?;
        let current = bodies.last().map_or(0, |(revision, _)| *revision as u64);
        if current == 0 {
            return Err(Fault::new("config.missing", "Recipe family is absent"));
        }
        if current != expected {
            return Err(
                Fault::new("config.revisionConflict", "Configuration has changed")
                    .param("currentRevision", current),
            );
        }
        let latest = bodies.last().expect("present").1.clone();
        let result = match &renaming.branch {
            None => {
                if name == family {
                    return Ok(latest);
                }
                let prefix = format!("{name}@%");
                if exists(tx, "SELECT EXISTS(SELECT 1 FROM Configs WHERE (Kind='recipeFamilies' AND Id=?) OR (Kind='recipes' AND (Id=? OR Id LIKE ?)))", &[name, name, &prefix]).await?
                    || exists(tx, "SELECT EXISTS(SELECT 1 FROM RecipeMembers WHERE Family=? OR Id=? OR Id LIKE ?)", &[name, name, &prefix]).await?
                {
                    return Err(taken());
                }
                let members: Vec<String> =
                    sqlx::query_scalar("SELECT Id FROM RecipeMembers WHERE Family=?")
                        .bind(family)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(database)?;
                for old in members {
                    let new = renaming.apply(&old).expect("family member");
                    renameMember(tx, &old, &new).await?;
                }
                sqlx::query("UPDATE RecipeMembers SET Family=? WHERE Family=?")
                    .bind(name)
                    .bind(family)
                    .execute(&mut *tx)
                    .await
                    .map_err(database)?;
                sqlx::query("UPDATE RecipeLegacyBranches SET Family=? WHERE Family=?")
                    .bind(name)
                    .bind(family)
                    .execute(&mut *tx)
                    .await
                    .map_err(database)?;
                let mut result = latest;
                for (revision, mut body) in bodies {
                    body["id"] = json!(name);
                    storeFamilyBody(tx, family, revision, &body).await?;
                    result = body;
                }
                result
            }
            Some(branch) => {
                if latest["branches"].get(branch).is_none() {
                    return Err(Fault::new("config.missing", "Recipe branch is absent"));
                }
                if name == branch {
                    return Ok(latest);
                }
                let old = format!("{family}@{branch}");
                let new = format!("{family}@{name}");
                if latest["branches"].get(name).is_some()
                    || exists(
                        tx,
                        "SELECT EXISTS(SELECT 1 FROM Configs WHERE Kind='recipes' AND Id=?)",
                        &[&new],
                    )
                    .await?
                    || exists(
                        tx,
                        "SELECT EXISTS(SELECT 1 FROM RecipeMembers WHERE Id=?)",
                        &[&new],
                    )
                    .await?
                {
                    return Err(taken());
                }
                renameMember(tx, &old, &new).await?;
                // Legacy assignments name branches; each stored revision follows.
                for (revision, mut body) in bodies {
                    let mut changed = false;
                    for target in body
                        .get_mut("legacyBranches")
                        .and_then(Value::as_object_mut)
                        .into_iter()
                        .flat_map(|map| map.values_mut())
                    {
                        if target.as_str() == Some(branch) {
                            *target = json!(name);
                            changed = true;
                        }
                    }
                    if changed {
                        storeFamilyBody(tx, family, revision, &body).await?;
                    }
                }
                let mut next: Value = familyBodies(tx, family).await?.pop().expect("present").1;
                let branches = next["branches"].as_object_mut().expect("validated");
                let overrides = branches.remove(branch).expect("present");
                branches.insert(name.to_owned(), overrides);
                let revision = expected + 1;
                next["revision"] = json!(revision);
                publish(tx, &next, expected).await?;
                sqlx::query(
                    "INSERT INTO Configs(Kind,Id,Revision,Body) VALUES('recipeFamilies',?,?,?)",
                )
                .bind(family)
                .bind(revision as i64)
                .bind(encode(&next)?)
                .execute(&mut *tx)
                .await
                .map_err(database)?;
                next
            }
        };
        renameGrants(tx, renaming).await?;
        renameTriggers(tx, renaming).await?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }

    /// Store a recomputed dependency digest for a trigger revision.
    pub async fn setTriggerDigest(&self, trigger: &str, revision: u64, digest: &str) -> Result<()> {
        sqlx::query(
            "UPDATE TriggerDefinitions SET DependencyDigest=? WHERE TriggerId=? AND Revision=?",
        )
        .bind(digest)
        .bind(trigger)
        .bind(revision as i64)
        .execute(&self.pool)
        .await
        .map_err(database)?;
        Ok(())
    }
}
