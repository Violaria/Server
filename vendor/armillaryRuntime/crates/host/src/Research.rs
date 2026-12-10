//! Host-owned network authority and frozen research configuration.
use crate::*;
use ArmillaryCore::{digest, Research::WebSearchProvider, StableJson};
use ArmillaryDrivers::Research::{
    SearchProviders,
    Network::{Egress, Network, Scope, parseUrl},
};

pub(crate) struct Research {
    pub(crate) providers: SearchProviders,
    pub(crate) reader: ArmillaryDrivers::Research::PageReader,
    pub(crate) descriptions: BTreeMap<String, String>,
    egressDigests: BTreeMap<String, String>,
}

pub(crate) fn validateEgress(
    egress: &BTreeMap<String, Egress>,
    secrets: &BTreeMap<String, PathBuf>,
) -> Result<()> {
    if egress.len() > 32
        || StableJson::toVec(egress).expect("config").len() > crate::Limits::RESEARCH_EGRESS_BYTES
    {
        return Err(Fault::new(
            "research.egressConfig",
            "Research egress configuration exceeds limits",
        ));
    }
    for (key, value) in egress {
        if key.is_empty()
            || key.len() > 64
            || !key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        {
            return Err(Fault::new(
                "research.egressConfig",
                "Invalid research egress reference",
            ));
        }
        Network::new(value.clone(), secrets.clone())?;
    }
    Ok(())
}

impl Research {
    pub fn new(config: &HostConfig, additional: Vec<Arc<dyn WebSearchProvider>>) -> Result<Self> {
        let mut providers = SearchProviders::default();
        let builtIn = ArmillaryDrivers::Research::builtIn(&config.researchEgress, &config.secrets)?;
        for provider in builtIn.into_iter().chain(additional) {
            providers.register(provider)?;
        }
        let egressDigests = config
            .researchEgress
            .iter()
            .map(|(key, value)| {
                // Secret reference names are frozen, contents may rotate independently.
                (
                    key.clone(),
                    digest(&StableJson::toVec(value).expect("config")),
                )
            })
            .collect();
        Ok(Self {
            providers,
            reader: ArmillaryDrivers::Research::PageReader::new(
                &config.researchEgress,
                config.secrets.clone(),
            )?,
            descriptions: config
                .toolDescriptions
                .iter()
                .filter(|(key, _)| crate::ResearchTools::owns(key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            egressDigests,
        })
    }

    pub fn capabilities(&self) -> ResearchCapabilities {
        ResearchCapabilities {
            providers: self.providers.manifests(),
            readerId: "htmlText".into(),
            mediaTypes: [
                "text/html",
                "text/plain",
                "text/markdown",
                "application/json",
            ]
            .map(str::to_owned)
            .to_vec(),
            configKinds: ["researchScopes", "searchInstances", "searchRecipes"]
                .into_iter()
                .map(|kind| {
                    let wire = ArmillaryCore::Configuration::wireType(kind)
                        .expect("the Protocol registers every research kind");
                    (kind.into(), wire.into())
                })
                .collect(),
            egressRefs: self.egressDigests.keys().cloned().collect(),
            collectionAvailable: Some(true),
            sessionToolsAvailable: !self.descriptions.is_empty(),
            tools: Some(self.descriptions.keys().cloned().collect()),
        }
    }

    pub fn validateScope(&self, scope: &ResearchScope) -> Result<()> {
        ValidateDocument("ResearchScope", &json!(scope))
            .map_err(|error| Fault::new("research.scope", error))?;
        if !self.egressDigests.contains_key(&scope.egressRef) {
            return Err(Fault::new(
                "research.egressMissing",
                "Research egress is unavailable in this Host",
            ));
        }
        if scope.allowedPorts.is_empty() || (!scope.publicWeb && scope.allowedOrigins.is_empty()) {
            return Err(Fault::new(
                "research.scope",
                "Network scope must authorize at least one destination and port",
            ));
        }
        for origin in &scope.allowedOrigins {
            let url = parseUrl(origin)?;
            if url.origin().ascii_serialization() != *origin {
                return Err(Fault::new(
                    "research.scope",
                    "Allowed destinations must be canonical origins",
                ));
            }
            Scope::from(scope).validateUrl(&url)?;
        }
        Ok(())
    }

    pub fn validateInstance(
        &self,
        instance: &WebSearchInstance,
        scope: &ResearchScope,
    ) -> Result<()> {
        self.validateScope(scope)?;
        self.providers
            .get(&instance.provider)?
            .validateInstance(instance, scope)
    }

    pub fn validateSearch(&self, search: &ResolvedWebSearch) -> Result<()> {
        self.validateInstance(&search.instance, &search.scope)?;
        self.providers
            .get(&search.instance.provider)?
            .validate(search)
    }

    fn digests(&self, snapshot: &ResearchSnapshot) -> Result<BTreeMap<String, String>> {
        snapshot
            .search
            .values()
            .map(|search| &search.scope)
            .chain(snapshot.fetchScope.iter())
            .map(|scope| {
                let digest = self.egressDigests.get(&scope.egressRef).ok_or_else(|| {
                    Fault::new(
                        "research.egressMissing",
                        "Pinned research egress is unavailable",
                    )
                })?;
                Ok((scope.egressRef.clone(), digest.clone()))
            })
            .collect()
    }

    pub fn pin(&self, snapshot: &mut SessionSnapshot) -> Result<()> {
        if let Some(research) = &mut snapshot.research {
            research.egressDigests = self.digests(research)?;
        }
        self.validateSnapshot(snapshot)
    }

    pub fn validateSnapshot(&self, snapshot: &SessionSnapshot) -> Result<()> {
        match (&snapshot.recipe.research, &snapshot.research) {
            (None, None) => Ok(()),
            (Some(binding), Some(resolved)) => self.validateBinding(binding, resolved),
            _ => Err(Fault::new(
                "research.binding",
                "Research binding and snapshot do not agree",
            )),
        }
    }

    pub fn validateBinding(
        &self,
        binding: &ResearchBinding,
        resolved: &ResearchSnapshot,
    ) -> Result<()> {
        ValidateDocument("ResearchBinding", &json!(binding))
            .map_err(|error| Fault::new("research.binding", error))?;
        ValidateDocument("ResearchSnapshot", &json!(resolved))
            .map_err(|error| Fault::new("research.binding", error))?;
        if (binding.search.is_empty() && binding.fetchScope.is_none())
            || binding.search.len() != resolved.search.len()
        {
            return Err(Fault::new(
                "research.binding",
                "Research binding must have an exact nonempty dependency closure",
            ));
        }
        for (alias, reference) in &binding.search {
            let search = resolved.search.get(alias).ok_or_else(|| {
                Fault::new("research.binding", "Pinned search binding is missing")
            })?;
            if search.recipe.id != reference.id || search.recipe.revision != reference.revision {
                return Err(Fault::new(
                    "research.binding",
                    "Pinned search recipe revision does not match",
                ));
            }
            self.validateSearch(search)?;
        }
        match (&binding.fetchScope, &resolved.fetchScope) {
            (Some(reference), Some(scope))
                if reference.id == scope.id && reference.revision == scope.revision =>
            {
                self.validateScope(scope)?
            }
            (None, None) => {}
            _ => {
                return Err(Fault::new(
                    "research.binding",
                    "Pinned page scope does not match",
                ));
            }
        }
        if resolved.egressDigests != self.digests(resolved)? {
            return Err(Fault::new(
                "research.egressChanged",
                "Pinned research egress changed; create a new Session with the intended policy",
            ));
        }
        Ok(())
    }

    pub fn pinBinding(
        &self,
        binding: &ResearchBinding,
        resolved: &mut ResearchSnapshot,
    ) -> Result<()> {
        resolved.egressDigests = self.digests(resolved)?;
        self.validateBinding(binding, resolved)
    }
}

impl Host {
    pub fn researchCapabilities(&self) -> ResearchCapabilities {
        self.research.capabilities()
    }
}

impl Host {
    pub async fn collectResearchPage(
        &self,
        caller: &Caller,
        request: ResearchCollectRequest,
    ) -> Result<ResearchCollectReceipt> {
        ValidateDocument("ResearchCollectRequest", &json!(request))
            .map_err(|error| Fault::new("research.collection", error))?;
        let session = self.reach(caller, &request.sessionId).await?;
        let archive = self
            .memoryArchiveConfig(&request.archive, &session.workspaceId)
            .await?;
        self.store
            .collectResearchPage(&archive, &session.workspaceId, &request)
            .await
    }
}
