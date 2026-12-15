//! Configurations name each other by ID. A resolution answers the revision
//! each ID resolves to: the one it has already used, or else the newest live
//! revision. A Session keeps the revisions of its resolution in its snapshot.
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
        let Revision = if ArmillaryServerPorts::Gateway::Kinds::All.contains(&Kind) {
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

    /// The exact revision `Reference`, a configuration of `Kind`, resolves to:
    /// the one the current resolution has used, or else the newest.
    pub async fn Exact(&self, Kind: &str, Reference: &ConfigRef) -> Result<VersionRef> {
        Ok(VersionRef {
            Id: Reference.Id.clone(),
            Revision: self.ResolvedRevision(Kind, &Reference.Id).await?,
        })
    }

    /// The stored configuration `Reference` of `Kind` resolves to. Its own
    /// references name their configurations by ID; a resolution records the
    /// revision each of them resolves to.
    pub async fn ResolvedConfig(&self, Kind: &str, Reference: &ConfigRef) -> Result<Value> {
        let Reference = self.Exact(Kind, Reference).await?;
        let Body = self
            .StoredConfig(Kind, &Reference.Id, Reference.Revision)
            .await?;
        self.RecordReferences(Kind, &Body).await?;
        Ok(Body)
    }

    /// Resolves every reference of `Body`, a configuration of `Kind` the
    /// current resolution loaded, so the Session records the revision of each
    /// configuration it can name. Outside a resolution nothing is recorded.
    pub async fn RecordReferences(&self, Kind: &str, Body: &Value) -> Result<()> {
        if Resolution.try_with(|_| ()).is_err() {
            return Ok(());
        }
        for (Pointer, Named) in ArmillaryServerPorts::Configuration::ReferenceSites(Kind, Body) {
            let Id = Body.pointer(&Pointer).expect("reference site")["Id"]
                .as_str()
                .expect("reference ID");
            self.ResolvedRevision(Named, Id)
                .await
                .map_err(|Error| Error.Param("Path", Pointer.clone()))?;
        }
        Ok(())
    }

    /// Checks that every reference of `Body`, a configuration of `Kind` about
    /// to be published, names a configuration that exists. A missing
    /// configuration names its reference path.
    pub async fn CheckReferences(&self, Kind: &str, Body: &Value) -> Result<()> {
        for (Pointer, Named) in ArmillaryServerPorts::Configuration::ReferenceSites(Kind, Body) {
            // A recipe family member names its family's recipes, which the family publishes.
            if Named == "Recipes" {
                continue;
            }
            let Id = Body.pointer(&Pointer).expect("reference site")["Id"]
                .as_str()
                .expect("reference ID");
            self.ResolvedRevision(Named, Id)
                .await
                .map_err(|Error| Error.Param("Path", Pointer.clone()))?;
        }
        Ok(())
    }
}

impl Store {
    /// An absent layer stays absent when reconstructing a frozen snapshot.
    async fn SettingsLayer(
        &self,
        Level: &str,
        Id: &str,
        Frozen: Option<&SettingsSnapshot>,
    ) -> Result<Option<SettingsLayer>> {
        let Kind = format!("{Level}Settings");
        let Revision = match Frozen {
            Some(Snapshot) => {
                let Source = Snapshot
                    .Levels
                    .iter()
                    .find(|Entry| Entry.Level == Level && Entry.Id == Id)
                    .ok_or_else(|| Fault::New("Snapshot.Mismatch", "Settings identity changed"))?;
                if Source.Revision == 0 {
                    return Ok(None);
                }
                if Recorded(&Kind, Id) != Some(Source.Revision) {
                    return Err(Fault::New("Snapshot.Mismatch", "Settings revision changed"));
                }
                Source.Revision
            }
            None => match self.ResolvedRevision(&Kind, Id).await {
                Ok(Revision) => Revision,
                Err(Error) if Error.Code == "Config.Missing" => return Ok(None),
                Err(Error) => return Err(Error),
            },
        };
        let Body = self.StoredConfig(&Kind, Id, Revision).await?;
        self.RecordReferences(&Kind, &Body).await?;
        Ok(Some(serde_json::from_value(Body).map_err(Database)?))
    }

    pub async fn SettingsLayers(
        &self,
        Owner: &str,
        Place: &str,
        Session: &str,
        Frozen: Option<&SettingsSnapshot>,
    ) -> Result<ArmillaryServerPorts::Layers::Layers> {
        Ok(ArmillaryServerPorts::Layers::Layers {
            Global: self.SettingsLayer("Global", "Global", Frozen).await?,
            User: self.SettingsLayer("User", Owner, Frozen).await?,
            Workspace: self.SettingsLayer("Workspace", Place, Frozen).await?,
            Project: Default::default(),
            Session: Session.into(),
            Owner: Owner.into(),
            Place: Place.into(),
        })
    }
}
