//! Host-owned network authority and frozen research configuration.
use crate::*;
use ArmillaryCore::{Digest, Research::WebSearchProvider, StableJson};
use ArmillaryDrivers::Research::{
    Network::{Egress, Network, ParseUrl, Scope},
    SearchProviders,
};

pub(crate) struct Research {
    pub(crate) Providers: SearchProviders,
    pub(crate) Reader: ArmillaryDrivers::Research::PageReader,
    pub(crate) Descriptions: BTreeMap<String, String>,
    EgressDigests: BTreeMap<String, String>,
}

pub(crate) fn ValidateEgress(
    Egress: &BTreeMap<String, Egress>,
    Secrets: &BTreeMap<String, PathBuf>,
) -> Result<()> {
    if Egress.len() > 32
        || StableJson::ToVec(Egress).expect("config").len() > crate::Limits::ResearchEgressBytes
    {
        return Err(Fault::New(
            "Research.EgressConfig",
            "Research egress configuration exceeds limits",
        ));
    }
    for (Key, Value) in Egress {
        if Key.is_empty()
            || Key.len() > 64
            || !Key
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || b"_-".contains(&Byte))
        {
            return Err(Fault::New(
                "Research.EgressConfig",
                "Invalid research egress reference",
            ));
        }
        Network::New(Value.clone(), Secrets.clone())?;
    }
    Ok(())
}

impl Research {
    pub fn New(Config: &HostConfig, Additional: Vec<Arc<dyn WebSearchProvider>>) -> Result<Self> {
        let mut Providers = SearchProviders::default();
        let BuiltIn = ArmillaryDrivers::Research::BuiltIn(&Config.ResearchEgress, &Config.Secrets)?;
        for Provider in BuiltIn.into_iter().chain(Additional) {
            Providers.Register(Provider)?;
        }
        let EgressDigests = Config
            .ResearchEgress
            .iter()
            .map(|(Key, Value)| {
                // Secret reference names are frozen, contents may rotate independently.
                (
                    Key.clone(),
                    Digest(&StableJson::ToVec(Value).expect("config")),
                )
            })
            .collect();
        Ok(Self {
            Providers,
            Reader: ArmillaryDrivers::Research::PageReader::New(
                &Config.ResearchEgress,
                Config.Secrets.clone(),
            )?,
            Descriptions: Config
                .ToolDescriptions
                .iter()
                .filter(|(Key, _)| crate::ResearchTools::Owns(Key))
                .map(|(Key, Value)| (Key.clone(), Value.clone()))
                .collect(),
            EgressDigests,
        })
    }

    pub fn Capabilities(&self) -> ResearchCapabilities {
        ResearchCapabilities {
            Providers: self.Providers.Manifests(),
            ReaderId: "htmlText".into(),
            MediaTypes: [
                "text/html",
                "text/plain",
                "text/markdown",
                "application/json",
            ]
            .map(str::to_owned)
            .to_vec(),
            ConfigKinds: ["ResearchScopes", "SearchInstances", "SearchRecipes"]
                .into_iter()
                .map(|Kind| {
                    let Wire = ArmillaryCore::Configuration::WireType(Kind)
                        .expect("the Protocol registers every research kind");
                    (Kind.into(), Wire.into())
                })
                .collect(),
            EgressRefs: self.EgressDigests.keys().cloned().collect(),
            CollectionAvailable: Some(true),
            SessionToolsAvailable: !self.Descriptions.is_empty(),
            Tools: Some(self.Descriptions.keys().cloned().collect()),
        }
    }

    pub fn ValidateScope(&self, Scope: &ResearchScope) -> Result<()> {
        ValidateDocument("ResearchScope", &json!(Scope))
            .map_err(|Error| Fault::New("Research.Scope", Error))?;
        if !self.EgressDigests.contains_key(&Scope.EgressRef) {
            return Err(Fault::New(
                "Research.EgressMissing",
                "Research egress is unavailable in this Host",
            ));
        }
        if Scope.AllowedPorts.is_empty() || (!Scope.PublicWeb && Scope.AllowedOrigins.is_empty()) {
            return Err(Fault::New(
                "Research.Scope",
                "Network scope must authorize at least one destination and port",
            ));
        }
        for Origin in &Scope.AllowedOrigins {
            let Url = ParseUrl(Origin)?;
            if Url.origin().ascii_serialization() != *Origin {
                return Err(Fault::New(
                    "Research.Scope",
                    "Allowed destinations must be canonical origins",
                ));
            }
            Scope::from(Scope).ValidateUrl(&Url)?;
        }
        Ok(())
    }

    pub fn ValidateInstance(
        &self,
        Instance: &WebSearchInstance,
        Scope: &ResearchScope,
    ) -> Result<()> {
        self.ValidateScope(Scope)?;
        self.Providers
            .Get(&Instance.Provider)?
            .ValidateInstance(Instance, Scope)
    }

    pub fn ValidateSearch(&self, Search: &ResolvedWebSearch) -> Result<()> {
        self.ValidateInstance(&Search.Instance, &Search.Scope)?;
        self.Providers
            .Get(&Search.Instance.Provider)?
            .Validate(Search)
    }

    fn Digests(&self, Snapshot: &ResearchSnapshot) -> Result<BTreeMap<String, String>> {
        Snapshot
            .Search
            .values()
            .map(|Search| &Search.Scope)
            .chain(Snapshot.FetchScope.iter())
            .map(|Scope| {
                let Digest = self.EgressDigests.get(&Scope.EgressRef).ok_or_else(|| {
                    Fault::New(
                        "Research.EgressMissing",
                        "Pinned research egress is unavailable",
                    )
                })?;
                Ok((Scope.EgressRef.clone(), Digest.clone()))
            })
            .collect()
    }

    pub fn Pin(&self, Snapshot: &mut SessionSnapshot) -> Result<()> {
        if let Some(Research) = &mut Snapshot.Research {
            Research.EgressDigests = self.Digests(Research)?;
        }
        self.ValidateSnapshot(Snapshot)
    }

    pub fn ValidateSnapshot(&self, Snapshot: &SessionSnapshot) -> Result<()> {
        match (&Snapshot.Recipe.Research, &Snapshot.Research) {
            (None, None) => Ok(()),
            (Some(Binding), Some(Resolved)) => self.ValidateBinding(Binding, Resolved),
            _ => Err(Fault::New(
                "Research.Binding",
                "Research binding and snapshot do not agree",
            )),
        }
    }

    pub fn ValidateBinding(
        &self,
        Binding: &ResearchBinding,
        Resolved: &ResearchSnapshot,
    ) -> Result<()> {
        ValidateDocument("ResearchBinding", &json!(Binding))
            .map_err(|Error| Fault::New("Research.Binding", Error))?;
        ValidateDocument("ResearchSnapshot", &json!(Resolved))
            .map_err(|Error| Fault::New("Research.Binding", Error))?;
        if (Binding.Search.is_empty() && Binding.FetchScope.is_none())
            || Binding.Search.len() != Resolved.Search.len()
        {
            return Err(Fault::New(
                "Research.Binding",
                "Research binding must have an exact nonempty dependency closure",
            ));
        }
        for (Alias, Reference) in &Binding.Search {
            let Search = Resolved.Search.get(Alias).ok_or_else(|| {
                Fault::New("Research.Binding", "Pinned search binding is missing")
            })?;
            // A reference by ID, as a configuration holds it, matches every revision.
            if Search.Recipe.Id != Reference.Id
                || (Reference.Resolved() && Search.Recipe.Revision != Reference.Revision)
            {
                return Err(Fault::New(
                    "Research.Binding",
                    "Pinned search recipe revision does not match",
                ));
            }
            self.ValidateSearch(Search)?;
        }
        match (&Binding.FetchScope, &Resolved.FetchScope) {
            (Some(Reference), Some(Scope))
                if Reference.Id == Scope.Id
                    && (!Reference.Resolved() || Reference.Revision == Scope.Revision) =>
            {
                self.ValidateScope(Scope)?
            }
            (None, None) => {}
            _ => {
                return Err(Fault::New(
                    "Research.Binding",
                    "Pinned page scope does not match",
                ));
            }
        }
        if Resolved.EgressDigests != self.Digests(Resolved)? {
            return Err(Fault::New(
                "Research.EgressChanged",
                "Pinned research egress changed; create a new Session with the intended policy",
            ));
        }
        Ok(())
    }

    pub fn PinBinding(
        &self,
        Binding: &ResearchBinding,
        Resolved: &mut ResearchSnapshot,
    ) -> Result<()> {
        Resolved.EgressDigests = self.Digests(Resolved)?;
        self.ValidateBinding(Binding, Resolved)
    }
}

impl Host {
    pub fn ResearchCapabilities(&self) -> ResearchCapabilities {
        self.Research.Capabilities()
    }
}

impl Host {
    pub async fn CollectResearchPage(
        &self,
        Caller: &Caller,
        Request: ResearchCollectRequest,
    ) -> Result<ResearchCollectReceipt> {
        ValidateDocument("ResearchCollectRequest", &json!(Request))
            .map_err(|Error| Fault::New("Research.Collection", Error))?;
        let Session = self.Reach(Caller, &Request.SessionId).await?;
        let Archive = self
            .MemoryArchiveConfig(&Request.Archive, &Session.WorkspaceId)
            .await?;
        self.Store
            .CollectResearchPage(&Archive, &Session.WorkspaceId, &Request)
            .await
    }
}
