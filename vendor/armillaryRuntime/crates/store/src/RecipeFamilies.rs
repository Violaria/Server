//! A family is edited as one document. Exact effective recipes remain available
//! to every consumer that already holds a frozen revision.
use super::ConfigurationRemoval::DeletedCondition;
use super::*;
use std::collections::BTreeSet;

// A literal recipe from an older database keeps ownership of its name.
const RootNames: &str = "SELECT m.Id FROM RecipeMembers m
    WHERE m.Id=m.Family AND m.Active=1 AND NOT EXISTS(
        SELECT 1 FROM Configs c WHERE c.Kind='Recipes' AND c.Id=m.Id || '@root')";

fn Invalid(Message: &str) -> Fault {
    Fault::New("Config.Invalid", Message)
}

fn Merge(Value: &mut Value, Patch: &Value) {
    let Some(Fields) = Patch.as_object() else {
        *Value = Patch.clone();
        return;
    };
    if !Value.is_object() {
        *Value = json!({});
    }
    let Object = Value.as_object_mut().expect("object");
    for (Key, Field) in Fields {
        if Field.is_null() {
            Object.remove(Key);
        } else {
            Merge(Object.entry(Key).or_insert(Value::Null), Field);
        }
    }
}

pub fn FamilyRecipes(Body: &Value) -> Result<BTreeMap<String, Value>> {
    ValidateDocument("RecipeFamily", Body).map_err(|E| Invalid(&E.to_string()))?;
    let Family = Body["Id"].as_str().expect("validated");
    if matches!(Family, "." | "..") {
        return Err(Invalid("Invalid recipe family name"));
    }
    let mut Result = BTreeMap::from([(Family.to_owned(), Body["Root"].clone())]);
    for (Branch, Overrides) in Body["Branches"].as_object().expect("validated") {
        if Overrides.get("Id").is_some() || Overrides.get("Revision").is_some() {
            return Err(Invalid("Branch overrides cannot set storage identity"));
        }
        let mut Effective = Body["Root"].clone();
        // A complete prompt choice replaces the root choice. A language-only
        // patch inherits the exact prompt ID and revision.
        if let Some(Slots) = Overrides["Prompts"].as_object() {
            for (Name, Choice) in Slots {
                let Replaces = Choice["Mode"] == "None" || Choice["Reference"].get("Id").is_some();
                if Replaces
                    && let Some(Slot) = Effective["Prompts"]
                        .get_mut(Name)
                        .and_then(Value::as_object_mut)
                {
                    Slot.remove("Reference");
                }
            }
        }
        Merge(&mut Effective, Overrides);
        // A branch names its primary model one way; the root's other way gives way.
        for (Named, Other) in [
            ("ModelRoute", "ModelBinding"),
            ("ModelBinding", "ModelRoute"),
        ] {
            if Overrides.get(Named).is_some_and(|Value| !Value.is_null()) {
                Effective.as_object_mut().expect("object").remove(Other);
            }
        }
        Result.insert(format!("{Family}@{Branch}"), Effective);
    }
    for (Id, Recipe) in &mut Result {
        if Id.len() > crate::Limits::ConfigurationIdBytes {
            return Err(Invalid("Recipe name exceeds the configuration ID limit"));
        }
        Recipe["Id"] = json!(Id);
        Recipe["Revision"] = json!(1);
        if Recipe.get("ModelRoute").is_some() == Recipe.get("ModelBinding").is_some() {
            return Err(Invalid("A recipe names either ModelRoute or ModelBinding")
                .Param("Recipe", Id.clone()));
        }
        ValidateDocument("AgentRecipe", Recipe)
            .map_err(|E| Invalid(&E.to_string()).Param("Recipe", Id.clone()))?;
    }
    Ok(Result)
}

fn LegacyBranches(Body: &Value) -> Option<&serde_json::Map<String, Value>> {
    Body.get("LegacyBranches")
        .and_then(Value::as_object)
        .filter(|Map| !Map.is_empty())
}

async fn CheckRootName(
    Tx: &mut SqliteConnection,
    Family: &str,
    Body: &Value,
    Expected: u64,
) -> Result<()> {
    if Expected == 0 {
        let Occupied: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Configs WHERE Kind='Recipes' AND Id=?)",
        )
        .bind(format!("{Family}@root"))
        .fetch_one(&mut *Tx)
        .await
        .map_err(Database)?;
        if Occupied {
            return Err(Invalid("The explicit root name is already in use"));
        }
    }
    if Body["Branches"].get("root").is_some() {
        let Existing: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM RecipeMembers WHERE Family=? AND Id=? AND Active=1)",
        )
        .bind(Family)
        .bind(format!("{Family}@root"))
        .fetch_one(&mut *Tx)
        .await
        .map_err(Database)?;
        if !Existing {
            return Err(Invalid(
                "The branch name root is reserved for the family root",
            ));
        }
    }
    Ok(())
}

pub(super) async fn Publish(Tx: &mut SqliteConnection, Body: &Value, Expected: u64) -> Result<()> {
    let Recipes = FamilyRecipes(Body)?;
    let Family = Body["Id"].as_str().expect("validated");
    let Mappings = LegacyBranches(Body);
    CheckRootName(Tx, Family, Body, Expected).await?;
    if Expected > 0 {
        let Old: String = sqlx::query_scalar(
            "SELECT Body FROM Configs WHERE Kind='RecipeFamilies' AND Id=? AND Revision=?",
        )
        .bind(Family)
        .bind(Expected as i64)
        .fetch_one(&mut *Tx)
        .await
        .map_err(Database)?;
        let Prior: Value = Decode(&Old)?;
        if LegacyBranches(&Prior) != Mappings {
            return Err(Invalid("Legacy assignments belong to the original import"));
        }
    }
    let Previous: BTreeSet<String> =
        sqlx::query_scalar("SELECT Id FROM RecipeMembers WHERE Family=? AND Active=1")
            .bind(Family)
            .fetch_all(&mut *Tx)
            .await
            .map_err(Database)?
            .into_iter()
            .collect();
    sqlx::query("UPDATE RecipeMembers SET Active=0 WHERE Family=?")
        .bind(Family)
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
    // Branches the publication drops are deleted like the family's members.
    let Dropped = Previous
        .iter()
        .filter(|Id| !Recipes.contains_key(*Id))
        .cloned()
        .collect();
    ConfigurationRemoval::RetireRecipes(Tx, &Dropped, None, None).await?;
    for (Id, mut Recipe) in Recipes {
        let Prior: Option<String> = sqlx::query_scalar(
            "SELECT Body FROM Configs WHERE Kind='Recipes' AND Id=? ORDER BY Revision DESC LIMIT 1",
        )
        .bind(&Id)
        .fetch_optional(&mut *Tx)
        .await
        .map_err(Database)?;
        let Owner: Option<String> =
            sqlx::query_scalar("SELECT Family FROM RecipeMembers WHERE Id=?")
                .bind(&Id)
                .fetch_optional(&mut *Tx)
                .await
                .map_err(Database)?;
        let Retired = ConfigurationRemoval::Deleted(Tx, "Recipes", &Id).await?;
        if Owner.as_deref().is_some_and(|Owner| Owner != Family)
            || (Id != Family && Prior.is_some() && Owner.is_none() && !Retired)
        {
            return Err(
                Invalid("An existing recipe already uses this branch name").Param("Recipe", Id)
            );
        }
        sqlx::query("INSERT INTO RecipeMembers(Id,Family,Active) VALUES(?,?,1) ON CONFLICT(Id) DO UPDATE SET Active=1")
            .bind(&Id).bind(Family).execute(&mut *Tx).await.map_err(Database)?;
        if let Some(Prior) = Prior {
            let Prior: Value = Decode(&Prior)?;
            Recipe["Revision"] = Prior["Revision"].clone();
            // A deleted member comes back as a new revision.
            if Owner.is_some() && Recipe == Prior && !Retired {
                continue;
            }
            Recipe["Revision"] = json!(
                Prior["Revision"]
                    .as_i64()
                    .and_then(|Rev| Rev.checked_add(1))
                    .ok_or_else(|| Invalid("Revision overflow"))?
            );
        }
        sqlx::query("INSERT INTO Configs(Kind,Id,Revision,Body) VALUES('Recipes',?,?,?)")
            .bind(&Id)
            .bind(Recipe["Revision"].as_i64())
            .bind(Encode(&Recipe)?)
            .execute(&mut *Tx)
            .await
            .map_err(Database)?;
    }
    if Expected == 0 {
        let Latest: i64 =
            sqlx::query_scalar("SELECT MAX(Revision) FROM Configs WHERE Kind='Recipes' AND Id=?")
                .bind(Family)
                .fetch_one(&mut *Tx)
                .await
                .map_err(Database)?;
        if Mappings.map_or(0, |Map| Map.len() as i64) != Latest - 1 {
            return Err(Invalid(
                "Choose a branch or the root for each existing revision",
            ));
        }
        for (Rev, Target) in Mappings.into_iter().flatten() {
            let Rev: i64 = Rev
                .parse()
                .map_err(|_| Invalid("Invalid legacy revision"))?;
            let Target = Target.as_str().expect("validated");
            let Id = if Target.is_empty() || Target == "root" {
                Family.to_owned()
            } else {
                if Body["Branches"].get(Target).is_none() {
                    return Err(Invalid("Unknown legacy branch destination"));
                }
                format!("{Family}@{Target}")
            };
            if Rev >= Latest {
                return Err(Invalid("Legacy revision did not exist before import"));
            }
            sqlx::query("INSERT INTO RecipeLegacyBranches(Family,Revision,Member) VALUES(?,?,?)")
                .bind(Family)
                .bind(Rev)
                .bind(Id)
                .execute(&mut *Tx)
                .await
                .map_err(Database)?;
        }
    }
    Ok(())
}

impl Store {
    pub async fn FamilyHead(&self, Reference: &VersionRef) -> Result<Option<VersionRef>> {
        let Row = sqlx::query("SELECT m.Id,m.Active,(SELECT MAX(Revision) FROM Configs WHERE Kind='Recipes' AND Id=m.Id) AS Revision FROM RecipeMembers m WHERE m.Id=COALESCE((SELECT Member FROM RecipeLegacyBranches WHERE Family=? AND Revision=?),?)")
            .bind(&Reference.Id).bind(i64::try_from(Reference.Revision).map_err(Database)?).bind(&Reference.Id)
            .fetch_optional(&self.Pool).await.map_err(Database)?;
        Row.map(|Row| {
            // A removed or deleted member has no head: a Session keeps the
            // revision it last resolved.
            if !Row.get::<bool, _>("Active") {
                return Ok(None);
            }
            Ok(Some(VersionRef {
                Id: Row.get("Id"),
                Revision: Row.get::<i64, _>("Revision") as u64,
            }))
        })
        .transpose()
        .map(Option::flatten)
    }

    /// Resolve a public recipe name without changing the stored grant or snapshot identity.
    pub async fn RecipeNames<'a>(&self, Name: &'a str) -> Result<(&'a str, String)> {
        let Family = match Name.split_once('@') {
            None => Name,
            Some((Family, "root")) => Family,
            Some(_) => return Ok((Name, Name.to_owned())),
        };
        let Query = format!("SELECT EXISTS(SELECT 1 FROM ({RootNames}) WHERE Id=?)");
        let Root: bool = sqlx::query_scalar(&Query)
            .bind(Family)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)?;
        if Root {
            return Ok((Family, format!("{Family}@root")));
        }
        Ok((Name, Name.to_owned()))
    }

    pub async fn RecipeHeads(&self) -> Result<Vec<(String, AgentRecipe)>> {
        let Query = format!("SELECT CASE WHEN r.Id IS NULL THEN c.Id ELSE c.Id || '@root' END AS Name, c.Body
            FROM Configs c LEFT JOIN RecipeMembers m ON m.Id=c.Id LEFT JOIN ({RootNames}) r ON r.Id=c.Id
            WHERE c.Kind='Recipes' AND COALESCE(m.Active,1)=1 AND NOT {DeletedCondition}
                AND c.Revision=(SELECT MAX(Revision) FROM Configs WHERE Kind='Recipes' AND Id=c.Id)
            ORDER BY c.Id");
        let Rows = sqlx::query(&Query)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?;
        Rows.iter()
            .map(|Row| Ok((Row.get("Name"), Decode(Row.get("Body"))?)))
            .collect()
    }
}

fn Taken() -> Fault {
    Fault::New(
        "Config.NameConflict",
        "Another recipe already uses this name",
    )
}

/// Maps the members of a family to their names after a rename.
#[derive(Debug, Clone)]
pub struct RecipeRenaming {
    pub Family: String,
    pub Branch: Option<String>,
    pub Name: String,
}

impl RecipeRenaming {
    /// The new name of a recipe, or None when the rename leaves it alone.
    pub fn Apply(&self, Recipe: &str) -> Option<String> {
        let (Family, Member) = match Recipe.split_once('@') {
            Some((Family, Member)) => (Family, Some(Member)),
            None => (Recipe, None),
        };
        if Family != self.Family {
            return None;
        }
        match (&self.Branch, Member) {
            (None, None) => Some(self.Name.clone()),
            (None, Some(Member)) => Some(format!("{}@{Member}", self.Name)),
            (Some(Branch), Some(Member)) if Member == Branch => {
                Some(format!("{Family}@{}", self.Name))
            }
            _ => None,
        }
    }
}

async fn Exists(Tx: &mut SqliteConnection, Query: &str, Values: &[&str]) -> Result<bool> {
    let mut Statement = sqlx::query_scalar(Query);
    for Value in Values {
        Statement = Statement.bind(*Value);
    }
    Statement.fetch_one(&mut *Tx).await.map_err(Database)
}

async fn RenameMember(Tx: &mut SqliteConnection, Old: &str, New: &str) -> Result<()> {
    let Rows: Vec<(i64, String)> =
        sqlx::query_as("SELECT Revision,Body FROM Configs WHERE Kind='Recipes' AND Id=?")
            .bind(Old)
            .fetch_all(&mut *Tx)
            .await
            .map_err(Database)?;
    for (Revision, Body) in Rows {
        let mut Body: Value = Decode(&Body)?;
        Body["Id"] = json!(New);
        sqlx::query("UPDATE Configs SET Id=?,Body=? WHERE Kind='Recipes' AND Id=? AND Revision=?")
            .bind(New)
            .bind(Encode(&Body)?)
            .bind(Old)
            .bind(Revision)
            .execute(&mut *Tx)
            .await
            .map_err(Database)?;
    }
    sqlx::query("INSERT INTO RecipeMembers(Id,Family,Active) SELECT ?,Family,Active FROM RecipeMembers WHERE Id=?")
        .bind(New).bind(Old).execute(&mut *Tx).await.map_err(Database)?;
    sqlx::query("UPDATE RecipeLegacyBranches SET Member=? WHERE Member=?")
        .bind(New)
        .bind(Old)
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
    sqlx::query("DELETE FROM RecipeMembers WHERE Id=?")
        .bind(Old)
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
    Ok(())
}

fn RenameIds(Ids: &mut Value, Renaming: &RecipeRenaming) -> bool {
    let mut Changed = false;
    for Id in Ids.as_array_mut().into_iter().flatten() {
        if let Some(New) = Id.as_str().and_then(|Old| Renaming.Apply(Old)) {
            *Id = json!(New);
            Changed = true;
        }
    }
    Changed
}

/// Recipe grants of principals and keys follow the rename.
async fn RenameGrants(Tx: &mut SqliteConnection, Renaming: &RecipeRenaming) -> Result<()> {
    for (Table, Column) in [("Principals", "Id"), ("PrincipalKeys", "KeyId")] {
        let Rows: Vec<(String, String)> =
            sqlx::query_as(&format!("SELECT {Column},Access FROM {Table}"))
                .fetch_all(&mut *Tx)
                .await
                .map_err(Database)?;
        for (Key, Access) in Rows {
            let mut Access: Value = Decode(&Access)?;
            if RenameIds(&mut Access["Grants"]["Recipes"]["Ids"], Renaming) {
                sqlx::query(&format!("UPDATE {Table} SET Access=? WHERE {Column}=?"))
                    .bind(Encode(&Access)?)
                    .bind(Key)
                    .execute(&mut *Tx)
                    .await
                    .map_err(Database)?;
            }
        }
    }
    Ok(())
}

/// Trigger definitions name their recipe; every stored revision follows the rename.
async fn RenameTriggers(Tx: &mut SqliteConnection, Renaming: &RecipeRenaming) -> Result<()> {
    let Rows: Vec<(String, i64, String)> =
        sqlx::query_as("SELECT TriggerId,Revision,Body FROM TriggerDefinitions")
            .fetch_all(&mut *Tx)
            .await
            .map_err(Database)?;
    for (Trigger, Revision, Body) in Rows {
        let mut Body: Value = Decode(&Body)?;
        let Some(New) = Body["Recipe"]["Id"]
            .as_str()
            .and_then(|Old| Renaming.Apply(Old))
        else {
            continue;
        };
        Body["Recipe"]["Id"] = json!(New);
        sqlx::query("UPDATE TriggerDefinitions SET Body=? WHERE TriggerId=? AND Revision=?")
            .bind(Encode(&Body)?)
            .bind(Trigger)
            .bind(Revision)
            .execute(&mut *Tx)
            .await
            .map_err(Database)?;
    }
    Ok(())
}

async fn FamilyBodies(Tx: &mut SqliteConnection, Family: &str) -> Result<Vec<(i64, Value)>> {
    let Rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT Revision,Body FROM Configs WHERE Kind='RecipeFamilies' AND Id=? ORDER BY Revision",
    )
    .bind(Family)
    .fetch_all(&mut *Tx)
    .await
    .map_err(Database)?;
    Rows.into_iter()
        .map(|(Revision, Body)| Ok((Revision, Decode(&Body)?)))
        .collect()
}

async fn StoreFamilyBody(
    Tx: &mut SqliteConnection,
    Family: &str,
    Revision: i64,
    Body: &Value,
) -> Result<()> {
    sqlx::query(
        "UPDATE Configs SET Id=?,Body=? WHERE Kind='RecipeFamilies' AND Id=? AND Revision=?",
    )
    .bind(Body["Id"].as_str())
    .bind(Encode(Body)?)
    .bind(Family)
    .bind(Revision)
    .execute(&mut *Tx)
    .await
    .map_err(Database)?;
    Ok(())
}

impl Store {
    /// Rename a family, or one of its branches, with the revision history of every
    /// renamed recipe. Returns the family's newest revision.
    pub async fn RenameRecipe(&self, Renaming: &RecipeRenaming, Expected: u64) -> Result<Value> {
        let Family = Renaming.Family.as_str();
        let Name = Renaming.Name.as_str();
        for Text in [Some(Family), Renaming.Branch.as_deref(), Some(Name)]
            .into_iter()
            .flatten()
        {
            if Text.is_empty()
                || Text.len() > 128
                || Text
                    .chars()
                    .any(|C| matches!(C, '@' | '/') || C.is_whitespace() || C.is_control())
            {
                return Err(Invalid("Invalid recipe name"));
            }
        }
        if Name == "root" || Renaming.Branch.as_deref() == Some("root") {
            return Err(Invalid(
                "The branch name root is reserved for the family root",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Tx: &mut SqliteConnection = &mut Transaction;
        let Bodies = FamilyBodies(Tx, Family).await?;
        let Current = Bodies.last().map_or(0, |(Revision, _)| *Revision as u64);
        if Current == 0 {
            return Err(Fault::New("Config.Missing", "Recipe family is absent"));
        }
        if Current != Expected {
            return Err(
                Fault::New("Config.RevisionConflict", "Configuration has changed")
                    .Param("CurrentRevision", Current),
            );
        }
        let Latest = Bodies.last().expect("present").1.clone();
        let Result = match &Renaming.Branch {
            None => {
                if Name == Family {
                    return Ok(Latest);
                }
                let Prefix = format!("{Name}@%");
                if Exists(Tx, "SELECT EXISTS(SELECT 1 FROM Configs WHERE (Kind='RecipeFamilies' AND Id=?) OR (Kind='Recipes' AND (Id=? OR Id LIKE ?)))", &[Name, Name, &Prefix]).await?
                    || Exists(Tx, "SELECT EXISTS(SELECT 1 FROM RecipeMembers WHERE Family=? OR Id=? OR Id LIKE ?)", &[Name, Name, &Prefix]).await?
                {
                    return Err(Taken());
                }
                let Members: Vec<String> =
                    sqlx::query_scalar("SELECT Id FROM RecipeMembers WHERE Family=?")
                        .bind(Family)
                        .fetch_all(&mut *Tx)
                        .await
                        .map_err(Database)?;
                for Old in Members {
                    let New = Renaming.Apply(&Old).expect("family member");
                    RenameMember(Tx, &Old, &New).await?;
                }
                sqlx::query("UPDATE RecipeMembers SET Family=? WHERE Family=?")
                    .bind(Name)
                    .bind(Family)
                    .execute(&mut *Tx)
                    .await
                    .map_err(Database)?;
                sqlx::query("UPDATE RecipeLegacyBranches SET Family=? WHERE Family=?")
                    .bind(Name)
                    .bind(Family)
                    .execute(&mut *Tx)
                    .await
                    .map_err(Database)?;
                let mut Result = Latest;
                for (Revision, mut Body) in Bodies {
                    Body["Id"] = json!(Name);
                    StoreFamilyBody(Tx, Family, Revision, &Body).await?;
                    Result = Body;
                }
                Result
            }
            Some(Branch) => {
                if Latest["Branches"].get(Branch).is_none() {
                    return Err(Fault::New("Config.Missing", "Recipe branch is absent"));
                }
                if Name == Branch {
                    return Ok(Latest);
                }
                let Old = format!("{Family}@{Branch}");
                let New = format!("{Family}@{Name}");
                if Latest["Branches"].get(Name).is_some()
                    || Exists(
                        Tx,
                        "SELECT EXISTS(SELECT 1 FROM Configs WHERE Kind='Recipes' AND Id=?)",
                        &[&New],
                    )
                    .await?
                    || Exists(
                        Tx,
                        "SELECT EXISTS(SELECT 1 FROM RecipeMembers WHERE Id=?)",
                        &[&New],
                    )
                    .await?
                {
                    return Err(Taken());
                }
                RenameMember(Tx, &Old, &New).await?;
                // Legacy assignments name branches; each stored revision follows.
                for (Revision, mut Body) in Bodies {
                    let mut Changed = false;
                    for Target in Body
                        .get_mut("LegacyBranches")
                        .and_then(Value::as_object_mut)
                        .into_iter()
                        .flat_map(|Map| Map.values_mut())
                    {
                        if Target.as_str() == Some(Branch) {
                            *Target = json!(Name);
                            Changed = true;
                        }
                    }
                    if Changed {
                        StoreFamilyBody(Tx, Family, Revision, &Body).await?;
                    }
                }
                let mut Next: Value = FamilyBodies(Tx, Family).await?.pop().expect("present").1;
                let Branches = Next["Branches"].as_object_mut().expect("validated");
                let Overrides = Branches.remove(Branch).expect("present");
                Branches.insert(Name.to_owned(), Overrides);
                let Revision = Expected + 1;
                Next["Revision"] = json!(Revision);
                Publish(Tx, &Next, Expected).await?;
                sqlx::query(
                    "INSERT INTO Configs(Kind,Id,Revision,Body) VALUES('RecipeFamilies',?,?,?)",
                )
                .bind(Family)
                .bind(Revision as i64)
                .bind(Encode(&Next)?)
                .execute(&mut *Tx)
                .await
                .map_err(Database)?;
                Next
            }
        };
        RenameGrants(Tx, Renaming).await?;
        RenameTriggers(Tx, Renaming).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }

    /// Store a recomputed dependency digest for a trigger revision.
    pub async fn SetTriggerDigest(&self, Trigger: &str, Revision: u64, Digest: &str) -> Result<()> {
        sqlx::query(
            "UPDATE TriggerDefinitions SET DependencyDigest=? WHERE TriggerId=? AND Revision=?",
        )
        .bind(Digest)
        .bind(Trigger)
        .bind(Revision as i64)
        .execute(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(())
    }
}
