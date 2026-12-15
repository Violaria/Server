//! Deleting a configuration records the deletion at the revision it removed.
//! Stored revisions stay readable for snapshots and History; lists and latest
//! reads skip a name whose newest revision is deleted, and publishing the name
//! again continues its revisions.
use super::*;
use ArmillaryServerPorts::Gateway::{Kinds, TargetReference};
use std::collections::BTreeSet;

/// Kinds whose configurations can be deleted.
const Deletable: &[&str] = &[
    "RecipeFamilies",
    "Recipes",
    "Bindings",
    "CapabilityBindings",
    "Instances",
    "Prompts",
    "Hooks",
    Kinds::Routes,
    Kinds::Policies,
];

/// SQL condition, over a `configs` row aliased `c`, that holds when the newest
/// revision of its configuration is deleted.
pub(super) const DeletedCondition: &str =
    "EXISTS(SELECT 1 FROM ConfigDeletions d WHERE d.Kind=c.Kind AND d.Id=c.Id
    AND d.Revision=(SELECT MAX(Revision) FROM Configs WHERE Kind=c.Kind AND Id=c.Id))";

fn NowMs() -> Result<i64> {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(Database)?
            .as_millis(),
    )
    .map_err(Database)
}

/// The newest stored revision of a configuration, whether or not it is deleted.
pub(super) async fn Newest(Tx: &mut SqliteConnection, Kind: &str, Id: &str) -> Result<Option<i64>> {
    sqlx::query_scalar("SELECT MAX(Revision) FROM Configs WHERE Kind=? AND Id=?")
        .bind(Kind)
        .bind(Id)
        .fetch_one(&mut *Tx)
        .await
        .map_err(Database)
}

/// Whether the newest revision of a configuration is deleted.
pub(super) async fn Deleted(Tx: &mut SqliteConnection, Kind: &str, Id: &str) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM ConfigDeletions WHERE Kind=? AND Id=?
            AND Revision=(SELECT MAX(Revision) FROM Configs WHERE Kind=? AND Id=?))",
    )
    .bind(Kind)
    .bind(Id)
    .bind(Kind)
    .bind(Id)
    .fetch_one(&mut *Tx)
    .await
    .map_err(Database)
}

async fn Record(
    Tx: &mut SqliteConnection,
    Removed: &DeletedConfig,
    Actor: Option<&str>,
    At: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO ConfigDeletions(Kind,Id,Revision,DeletedAtUnixMs,Actor) VALUES(?,?,?,?,?)",
    )
    .bind(&Removed.Kind)
    .bind(&Removed.Id)
    .bind(i64::try_from(Removed.Revision).map_err(Database)?)
    .bind(At)
    .bind(Actor)
    .execute(&mut *Tx)
    .await
    .map_err(Database)?;
    Ok(())
}

fn InUse(References: Vec<(String, String)>) -> Fault {
    Fault::New("Config.InUse", "Other configurations still name it").Param(
        "References",
        References
            .into_iter()
            .map(|(Kind, Id)| json!({"Kind": Kind, "Id": Id}))
            .collect::<Vec<_>>(),
    )
}

/// The ways grants and trigger definitions may spell the recipes `names`: a
/// family root is also reachable as `Family@root`.
fn Spellings(Names: &BTreeSet<String>) -> BTreeSet<String> {
    Names
        .iter()
        .flat_map(|Name| {
            let Root = (!Name.contains('@')).then(|| format!("{Name}@root"));
            std::iter::once(Name.clone()).chain(Root)
        })
        .collect()
}

/// Refuses while a current trigger definition names one of the recipes.
async fn CheckTriggers(Tx: &mut SqliteConnection, Names: &BTreeSet<String>) -> Result<()> {
    let Rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT d.TriggerId,d.Body FROM Triggers t
            JOIN TriggerDefinitions d ON d.TriggerId=t.Id AND d.Revision=t.Revision
            WHERE t.State!='Deleted' ORDER BY d.TriggerId",
    )
    .fetch_all(&mut *Tx)
    .await
    .map_err(Database)?;
    let Names = Spellings(Names);
    let mut References = Vec::new();
    for (Trigger, Body) in Rows {
        let Body: Value = Decode(&Body)?;
        if Body["Recipe"]["Id"]
            .as_str()
            .is_some_and(|Recipe| Names.contains(Recipe))
        {
            References.push(("Triggers".to_owned(), Trigger));
        }
    }
    if References.is_empty() {
        Ok(())
    } else {
        Err(InUse(References))
    }
}

/// Recipe grants of principals and keys no longer list deleted recipes.
async fn DropGrants(Tx: &mut SqliteConnection, Names: &BTreeSet<String>) -> Result<()> {
    let Names = Spellings(Names);
    for (Table, Column) in [("Principals", "Id"), ("PrincipalKeys", "KeyId")] {
        let Rows: Vec<(String, String)> =
            sqlx::query_as(&format!("SELECT {Column},Access FROM {Table}"))
                .fetch_all(&mut *Tx)
                .await
                .map_err(Database)?;
        for (Key, Access) in Rows {
            let mut Access: Value = Decode(&Access)?;
            let Some(Ids) = Access["Grants"]["Recipes"]["Ids"].as_array_mut() else {
                continue;
            };
            let Before = Ids.len();
            Ids.retain(|Id| Id.as_str().is_none_or(|Id| !Names.contains(Id)));
            if Ids.len() != Before {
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

/// Records the deletion of recipes that are not deleted yet, after checking
/// that no current trigger names them, and removes them from grants.
pub(super) async fn RetireRecipes(
    Tx: &mut SqliteConnection,
    Names: &BTreeSet<String>,
    Actor: Option<&str>,
    At: Option<i64>,
) -> Result<Vec<DeletedConfig>> {
    let mut Removed = Vec::new();
    for Name in Names {
        if let Some(Revision) = Newest(Tx, "Recipes", Name).await?
            && !Deleted(Tx, "Recipes", Name).await?
        {
            Removed.push(DeletedConfig {
                Kind: "Recipes".into(),
                Id: Name.clone(),
                Revision: u64::try_from(Revision).map_err(Database)?,
            });
        }
    }
    if Removed.is_empty() {
        return Ok(Removed);
    }
    let Retired = Removed.iter().map(|Item| Item.Id.clone()).collect();
    CheckTriggers(Tx, &Retired).await?;
    let At = match At {
        Some(At) => At,
        None => NowMs()?,
    };
    for Item in &Removed {
        Record(Tx, Item, Actor, At).await?;
    }
    DropGrants(Tx, &Retired).await?;
    Ok(Removed)
}

/// Refuses while the newest revision of a configuration, or a current gateway
/// Route, names configuration `id` of `kind`.
async fn CheckReferences(Tx: &mut SqliteConnection, Kind: &str, Id: &str) -> Result<()> {
    let References = CurrentReferences(Tx, Kind, Id).await?;
    if References.is_empty() {
        Ok(())
    } else {
        Err(InUse(References))
    }
}

pub(super) async fn CurrentReferences(
    Tx: &mut SqliteConnection,
    Kind: &str,
    Id: &str,
) -> Result<Vec<(String, String)>> {
    let mut References = Vec::new();
    for Referring in ArmillaryServerPorts::Configuration::ReferringKinds(Kind) {
        // Members of a family that no longer list them are not current.
        let Query = format!(
            "SELECT c.Id,c.Body FROM Configs c LEFT JOIN RecipeMembers m ON c.Kind='Recipes' AND m.Id=c.Id
                WHERE c.Kind=? AND COALESCE(m.Active,1)=1 AND NOT {DeletedCondition}
                    AND c.Revision=(SELECT MAX(Revision) FROM Configs WHERE Kind=c.Kind AND Id=c.Id)
                ORDER BY c.Id"
        );
        let Rows: Vec<(String, String)> = sqlx::query_as(&Query)
            .bind(Referring)
            .fetch_all(&mut *Tx)
            .await
            .map_err(Database)?;
        for (Other, Body) in Rows {
            if Referring == Kind && Other == Id {
                continue;
            }
            if ArmillaryServerPorts::Configuration::Names(Referring, &Decode(&Body)?, Kind, Id) {
                References.push((Referring.to_owned(), Other));
            }
        }
    }
    let Routes: Vec<(String, String)> = sqlx::query_as(
        "SELECT h.Id,v.Body FROM GatewayConfigHeads h JOIN GatewayConfigVersions v USING(Kind,Id,Revision)
            WHERE h.Kind=? ORDER BY h.Id",
    )
    .bind(Kinds::Routes)
    .fetch_all(&mut *Tx)
    .await
    .map_err(Database)?;
    for (Route, Body) in Routes {
        let GatewayConfiguration::Routes(Entry) = Decode(&Body)? else {
            continue;
        };
        // A route names its policy and its candidates.
        if (Kind == Kinds::Policies && Entry.Value.Policy.Id == Id)
            || Entry.Value.Candidates.iter().any(|Candidate| {
                let (Named, Reference) = TargetReference(&Candidate.Target);
                Named == Kind && Reference.Id == Id
            })
        {
            References.push((Kinds::Routes.to_owned(), Route));
        }
    }
    Ok(References)
}

pub(super) async fn WithdrawBinding(
    Tx: &mut SqliteConnection,
    Source: &VersionRef,
    Actor: Option<&str>,
) -> Result<()> {
    CheckReferences(Tx, "Bindings", &Source.Id).await?;
    let Removed = DeletedConfig {
        Kind: "Bindings".into(),
        Id: Source.Id.clone(),
        Revision: Source.Revision,
    };
    Record(Tx, &Removed, Actor, NowMs()?).await
}

/// Withdraws the current instance policy and prices of a deleted instance from
/// the gateway configuration; their revisions stay readable.
async fn RetireGatewayConfigs(
    Tx: &mut SqliteConnection,
    Instance: &str,
    Actor: Option<&str>,
    At: i64,
) -> Result<Vec<DeletedConfig>> {
    let Rows: Vec<(String, String, i64, String)> = sqlx::query_as(
        "SELECT h.Kind,h.Id,h.Revision,v.Body FROM GatewayConfigHeads h
            JOIN GatewayConfigVersions v USING(Kind,Id,Revision)
            WHERE h.Kind IN (?,?) ORDER BY h.Kind,h.Id",
    )
    .bind(Kinds::InstancePolicies)
    .bind(Kinds::Prices)
    .fetch_all(&mut *Tx)
    .await
    .map_err(Database)?;
    let mut Removed = Vec::new();
    for (Kind, Id, Revision, Body) in Rows {
        let Owner = match Decode(&Body)? {
            GatewayConfiguration::InstancePolicies(Entry) => Entry.Value.Instance.Id,
            GatewayConfiguration::Prices(Entry) => match Entry.Value.Instance {
                Some(Instance) => Instance.Id,
                None => continue,
            },
            _ => continue,
        };
        if Owner != Instance {
            continue;
        }
        sqlx::query("DELETE FROM GatewayConfigHeads WHERE Kind=? AND Id=?")
            .bind(&Kind)
            .bind(&Id)
            .execute(&mut *Tx)
            .await
            .map_err(Database)?;
        // The policy's hold on its instance revision ends with it, so the
        // name can serve a re-created instance.
        if Kind == Kinds::InstancePolicies {
            sqlx::query("DELETE FROM GatewayInstances WHERE ConfigId=?")
                .bind(&Id)
                .execute(&mut *Tx)
                .await
                .map_err(Database)?;
        }
        let Item = DeletedConfig {
            Kind,
            Id,
            Revision: u64::try_from(Revision).map_err(Database)?,
        };
        Record(Tx, &Item, Actor, At).await?;
        Removed.push(Item);
    }
    Ok(Removed)
}

/// The revision a gateway configuration had when it was withdrawn, if its
/// head was removed by a deletion.
pub(super) async fn RetiredGatewayRevision(
    Tx: &mut SqliteConnection,
    Kind: &str,
    Id: &str,
) -> Result<Option<i64>> {
    sqlx::query_scalar("SELECT MAX(Revision) FROM ConfigDeletions WHERE Kind=? AND Id=?")
        .bind(Kind)
        .bind(Id)
        .fetch_one(&mut *Tx)
        .await
        .map_err(Database)
}

/// Withdraws gateway route or policy `id` at revision `expected`: its head
/// and a route's names go, its revisions stay readable.
async fn DeleteGatewayHead(
    Tx: &mut SqliteConnection,
    Kind: &str,
    Id: &str,
    Expected: u64,
    Actor: Option<&str>,
    At: i64,
) -> Result<DeletedConfig> {
    let Current: Option<i64> =
        sqlx::query_scalar("SELECT Revision FROM GatewayConfigHeads WHERE Kind=? AND Id=?")
            .bind(Kind)
            .bind(Id)
            .fetch_optional(&mut *Tx)
            .await
            .map_err(Database)?;
    let Some(Current) = Current else {
        return Err(Fault::New("Config.Missing", "Configuration does not exist")
            .Param("Kind", Kind)
            .Param("Id", Id));
    };
    let Current = u64::try_from(Current).map_err(Database)?;
    if Current != Expected {
        return Err(
            Fault::New("Config.RevisionConflict", "Configuration has changed")
                .Param("CurrentRevision", Current),
        );
    }
    CheckReferences(Tx, Kind, Id).await?;
    sqlx::query("DELETE FROM GatewayConfigHeads WHERE Kind=? AND Id=?")
        .bind(Kind)
        .bind(Id)
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
    if Kind == Kinds::Routes {
        sqlx::query("DELETE FROM GatewayRouteNames WHERE RouteId=?")
            .bind(Id)
            .execute(&mut *Tx)
            .await
            .map_err(Database)?;
    }
    let Removed = DeletedConfig {
        Kind: Kind.into(),
        Id: Id.into(),
        Revision: Current,
    };
    Record(Tx, &Removed, Actor, At).await?;
    Ok(Removed)
}

impl Store {
    /// Deletes configuration `id` of `kind` at its current revision. A recipe
    /// family takes its member recipes with it, an instance its instance
    /// policy and prices.
    pub async fn DeleteConfig(
        &self,
        Kind: &str,
        Id: &str,
        Expected: u64,
        Actor: Option<&str>,
    ) -> Result<ConfigDeletion> {
        if !Deletable.contains(&Kind) {
            return Err(Fault::New(
                "Config.Kind",
                "Configurations of this kind cannot be deleted",
            )
            .Param("Kind", Kind));
        }
        let At = NowMs()?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Tx: &mut SqliteConnection = &mut Transaction;
        if Kind == Kinds::Routes || Kind == Kinds::Policies {
            let Removed = DeleteGatewayHead(Tx, Kind, Id, Expected, Actor, At).await?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(ConfigDeletion {
                Kind: Kind.into(),
                Id: Id.into(),
                Revision: Removed.Revision,
                Deleted: vec![Removed],
            });
        }
        let Current = match Newest(Tx, Kind, Id).await? {
            Some(Revision) if !Deleted(Tx, Kind, Id).await? => {
                u64::try_from(Revision).map_err(Database)?
            }
            _ => {
                return Err(Fault::New("Config.Missing", "Configuration does not exist")
                    .Param("Kind", Kind)
                    .Param("Id", Id));
            }
        };
        if Current != Expected {
            return Err(
                Fault::New("Config.RevisionConflict", "Configuration has changed")
                    .Param("CurrentRevision", Current),
            );
        }
        let Main = DeletedConfig {
            Kind: Kind.into(),
            Id: Id.into(),
            Revision: Current,
        };
        let mut Removed = Vec::new();
        match Kind {
            "Recipes" => {
                let Family: Option<String> =
                    sqlx::query_scalar("SELECT Family FROM RecipeMembers WHERE Id=?")
                        .bind(Id)
                        .fetch_optional(&mut *Tx)
                        .await
                        .map_err(Database)?;
                if let Some(Family) = Family {
                    return Err(Fault::New(
                        "Config.Invalid",
                        "Delete or edit the owning recipe family",
                    )
                    .Param("Family", Family));
                }
                Removed =
                    RetireRecipes(Tx, &BTreeSet::from([Id.to_owned()]), Actor, Some(At)).await?;
            }
            "RecipeFamilies" => {
                let Members: BTreeSet<String> =
                    sqlx::query_scalar("SELECT Id FROM RecipeMembers WHERE Family=? AND Active=1")
                        .bind(Id)
                        .fetch_all(&mut *Tx)
                        .await
                        .map_err(Database)?
                        .into_iter()
                        .collect();
                Record(Tx, &Main, Actor, At).await?;
                Removed.push(Main);
                Removed.extend(RetireRecipes(Tx, &Members, Actor, Some(At)).await?);
                sqlx::query("UPDATE RecipeMembers SET Active=0 WHERE Family=?")
                    .bind(Id)
                    .execute(&mut *Tx)
                    .await
                    .map_err(Database)?;
            }
            _ => {
                CheckReferences(Tx, Kind, Id).await?;
                Record(Tx, &Main, Actor, At).await?;
                Removed.push(Main);
                if Kind == "Instances" {
                    Removed.extend(RetireGatewayConfigs(Tx, Id, Actor, At).await?);
                }
            }
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(ConfigDeletion {
            Kind: Kind.into(),
            Id: Id.into(),
            Revision: Current,
            Deleted: Removed,
        })
    }
}
