//! The provider cached contents of a Session go with it: closing or deleting
//! the Session deletes them at their providers and removes their records.
use super::*;

impl GatewayService {
    /// Deletes the cached contents of `session` at the providers that can be
    /// reached and removes their records. One a provider keeps expires by its
    /// lifetime.
    pub(crate) async fn ReleaseCachedContents(&self, Session: &str) -> Result<()> {
        for Content in self.Store.SessionCachedContents(Session).await? {
            let Some(Name) = &Content.Name else {
                continue;
            };
            let Instance = self
                .Store
                .Config("Instances", &Content.Instance.Id, Content.Instance.Revision)
                .await
                .and_then(|Body| {
                    serde_json::from_value::<BackendInstance>(Body)
                        .map_err(|Error| Fault::New("Config.Invalid", Error.to_string()))
                });
            let Deleted = match Instance {
                Ok(Instance) => {
                    ArmillaryDrivers::Native::DeleteCachedContent(
                        &self.Driver.Transport,
                        &Instance,
                        Name,
                    )
                    .await
                }
                Err(Error) => Err(Error),
            };
            crate::Supervision::Settled("Deleting a cached content", Deleted);
        }
        self.Store.ForgetSessionCachedContents(Session).await
    }
}
