//! The connection store keeps revisions. Registered services own their public identities.
use super::*;
use ArmillaryServerPorts::CapabilityService;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Domain {
    LanguageModel,
    Capability(CapabilityService),
}

impl Domain {
    fn Group(self, Directory: &mut ServiceDirectory) -> &mut ServiceGroup {
        match self {
            Self::LanguageModel => &mut Directory.LanguageModels,
            Self::Capability(CapabilityService::SpecializedInference) => {
                &mut Directory.SpecializedInference
            }
            Self::Capability(CapabilityService::KnowledgeSource) => &mut Directory.KnowledgeSources,
            Self::Capability(CapabilityService::MailAccount) => &mut Directory.MailAccounts,
        }
    }
}

impl ConfigurationService {
    fn Domain(&self, Driver: &str) -> Option<Domain> {
        if ArmillaryServerPorts::Configuration::Internal(Driver) {
            return None;
        }
        if self.Driver.Contains(Driver) {
            return Some(Domain::LanguageModel);
        }
        self.Capabilities
            .Driver(Driver)
            .ok()
            .map(|Entry| Domain::Capability(Entry.Service()))
    }

    pub(crate) fn RequireInferenceDriver(&self, Driver: &str) -> Result<()> {
        match self.Domain(Driver) {
            Some(
                Domain::LanguageModel | Domain::Capability(CapabilityService::SpecializedInference),
            ) => Ok(()),
            _ => Err(
                Fault::New("Request.Invalid", "Pricing requires an inference service")
                    .Param("Driver", Driver),
            ),
        }
    }

    pub(crate) async fn RequireInference(&self, Id: &str) -> Result<()> {
        let Body = self
            .Store
            .ResolvedConfig("Instances", &ConfigRef { Id: Id.into() })
            .await?;
        let Instance: BackendInstance = Decode(&Body)?;
        self.RequireInferenceDriver(&Instance.Driver)
    }

    pub(super) async fn CheckServiceRevision(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Revision > 1 {
            let Prior: BackendInstance = Decode(
                &self
                    .Store
                    .StoredConfig("Instances", &Instance.Id, Instance.Revision - 1)
                    .await?,
            )?;
            if self.Domain(&Prior.Driver) != self.Domain(&Instance.Driver) {
                return Err(Fault::New(
                    "Config.Invalid",
                    "Changing service domain requires a new connection identity",
                ));
            }
        }
        Ok(())
    }

    /// Public driver identities and active connection heads. Credentials, endpoint details and
    /// driver parameters belong to configuration reads, never to a directory entry.
    pub async fn Services(&self) -> Result<ServiceDirectory> {
        let Empty = || ServiceGroup {
            Drivers: Vec::new(),
            Items: Vec::new(),
        };
        let mut Directory = ServiceDirectory {
            LanguageModels: Empty(),
            SpecializedInference: Empty(),
            KnowledgeSources: Empty(),
            MailAccounts: Empty(),
        };
        for Driver in self.Drivers().Items {
            if let Some(Domain) = self.Domain(&Driver.Id) {
                Domain.Group(&mut Directory).Drivers.push(Driver.Id);
            }
        }
        for (Identity, Specialized) in self.Store.ServiceConnections().await? {
            let Some(Owner) = self.Domain(&Identity.Driver) else {
                continue;
            };
            // A multi-purpose provider may be connected solely for embeddings, OCR or media.
            let Group = match (Owner, Specialized) {
                (Domain::LanguageModel, true) => &mut Directory.SpecializedInference,
                _ => Owner.Group(&mut Directory),
            };
            Group.Items.push(Identity);
        }
        Ok(Directory)
    }
}
