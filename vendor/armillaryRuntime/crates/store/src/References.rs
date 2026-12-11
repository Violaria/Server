//! Configurations name each other by ID. Loading a configuration writes the
//! revision each of its references resolves to: the one a resolution has
//! already used, or else the newest live revision.
use super::*;
use std::cell::RefCell;

/// The revision each configuration ID resolved to, by kind and ID.
pub type Revisions = BTreeMap<String, BTreeMap<String, u64>>;

tokio::task_local! {
    /// The revisions of the resolution in progress.
    static Resolution: RefCell<Revisions>;
}

/// Runs `Work` as one resolution: an ID resolves to the revision in `Pinned`,
/// or else to its newest revision, which later references in `Work` reuse.
/// Returns the result with every revision the resolution used.
pub async fn Resolving<T>(
    Pinned: Revisions,
    Work: impl std::future::Future<Output = Result<T>>,
) -> Result<(T, Revisions)> {
    Resolution
        .scope(RefCell::new(Pinned), async {
            let Value = Work.await?;
            Ok((Value, Resolution.with(|Used| Used.borrow().clone())))
        })
        .await
}

fn Recorded(Kind: &str, Id: &str) -> Option<u64> {
    Resolution
        .try_with(|Used| Used.borrow().get(Kind).and_then(|Ids| Ids.get(Id)).copied())
        .ok()
        .flatten()
}

fn Record(Kind: &str, Id: &str, Revision: u64) {
    let Recorded = Resolution.try_with(|Used| {
        Used.borrow_mut()
            .entry(Kind.to_owned())
            .or_default()
            .insert(Id.to_owned(), Revision);
    });
    match Recorded {
        Ok(()) => {}
        // Outside a resolution each load resolves on its own and no Session keeps the revision.
        Err(_Outside) => {}
    }
}

impl Store {
    /// The revision `Id` of `Kind` resolves to in the current resolution.
    pub async fn ResolvedRevision(&self, Kind: &str, Id: &str) -> Result<u64> {
        if let Some(Revision) = Recorded(Kind, Id) {
            return Ok(Revision);
        }
        let Revision = if ArmillaryCore::Gateway::Kinds::All.contains(&Kind) {
            let Revision: Option<i64> =
                sqlx::query_scalar("SELECT Revision FROM GatewayConfigHeads WHERE Kind=? AND Id=?")
                    .bind(Kind)
                    .bind(Id)
                    .fetch_optional(&self.Pool)
                    .await
                    .map_err(Database)?;
            u64::try_from(Revision.ok_or_else(|| {
                Fault::New(
                    "Gateway.ConfigMissing",
                    "Gateway configuration does not exist",
                )
                .Param("Kind", Kind)
                .Param("Id", Id)
            })?)
            .map_err(Database)?
        } else {
            self.LatestConfig(Kind, Id).await?.Revision
        };
        Record(Kind, Id, Revision);
        Ok(Revision)
    }

    /// `Reference` with its revision: the one it names, or the one its ID resolves to.
    pub async fn Exact(&self, Kind: &str, Reference: &VersionRef) -> Result<VersionRef> {
        if Reference.Resolved() {
            return Ok(Reference.clone());
        }
        Ok(VersionRef {
            Id: Reference.Id.clone(),
            Revision: self.ResolvedRevision(Kind, &Reference.Id).await?,
        })
    }

    /// A stored configuration with the resolved revision written into each of its references.
    pub async fn ResolvedConfig(&self, Kind: &str, Reference: &VersionRef) -> Result<Value> {
        let Reference = self.Exact(Kind, Reference).await?;
        let mut Body = self
            .StoredConfig(Kind, &Reference.Id, Reference.Revision)
            .await?;
        self.PinReferences(Kind, &mut Body).await?;
        Ok(Body)
    }

    /// Writes the resolved revision into every reference of `Body`, a stored
    /// configuration of `Kind`. A missing configuration names its reference path.
    pub async fn PinReferences(&self, Kind: &str, Body: &mut Value) -> Result<()> {
        for (Pointer, Named) in ArmillaryCore::Configuration::ReferenceSites(Kind, Body) {
            let Reference = Body.pointer(&Pointer).expect("reference site");
            if Reference["Revision"]
                .as_u64()
                .is_some_and(|Revision| Revision != 0)
            {
                continue;
            }
            let Id = Reference["Id"].as_str().expect("reference ID").to_owned();
            let Revision = self
                .ResolvedRevision(Named, &Id)
                .await
                .map_err(|Error| Error.Param("Path", Pointer.clone()))?;
            Body.pointer_mut(&Pointer).expect("reference site")["Revision"] = json!(Revision);
        }
        Ok(())
    }

    /// Checks that every reference of `Body`, a configuration of `Kind` about to
    /// be published, names a configuration that exists, and removes its revision.
    pub async fn NormalizeReferences(&self, Kind: &str, Body: &mut Value) -> Result<()> {
        ArmillaryCore::Configuration::StripRevisions(Kind, Body);
        for (Pointer, Named) in ArmillaryCore::Configuration::ReferenceSites(Kind, Body) {
            let Id = Body.pointer(&Pointer).expect("reference site")["Id"]
                .as_str()
                .expect("reference ID")
                .to_owned();
            // A recipe family member names its family's recipes, which the family publishes.
            if Named == "Recipes" {
                continue;
            }
            self.ResolvedRevision(Named, &Id)
                .await
                .map_err(|Error| Error.Param("Path", Pointer.clone()))?;
        }
        Ok(())
    }
}
