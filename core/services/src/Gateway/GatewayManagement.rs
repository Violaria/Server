//! Shared embedded/HTTP management boundary. Transport owns remote authentication.
//! These operations cannot dispatch arbitrary inference or edit accepted ledger facts.
use super::*;
use ArmillaryServerPorts::Gateway::{
    Dispatch::ModelDispatch, GatewayConfigurationStore, Ledger::GatewayLedger,
};

fn Decode<T: serde::de::DeserializeOwned>(Value: Value) -> Result<T> {
    serde_json::from_value(Value).map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))
}

impl GatewayService {
    pub async fn ResourceObservations(&self) -> Vec<ResourceGroupObservation> {
        self.Driver
            .Scheduler()
            .Observe()
            .await
            .into_iter()
            .map(|Group| ResourceGroupObservation {
                Name: Group.Name,
                Capacity: Group.Capacity,
                Available: Group.Available,
                Queued: Group.Queued,
            })
            .collect()
    }

    pub async fn GatewayOperation(
        &self,
        Caller: &Caller,
        Operation: &str,
        Input: Value,
    ) -> Result<Value> {
        let (_, RequestSchema, ResponseSchema, OperationId) = GatewayOperations
            .iter()
            .find(|(Path, ..)| *Path == Operation)
            .ok_or_else(|| Fault::New("Gateway.OperationNotFound", "Unknown gateway operation"))?;
        let Scope = HttpRoutes
            .iter()
            .find(|Route| Route.Operation == *OperationId)
            .and_then(|Route| Route.Scope)
            .ok_or_else(|| {
                Fault::New(
                    "Gateway.OperationNotFound",
                    "Missing gateway operation scope",
                )
            })?;
        let Scope: Scope = Decode(json!(Scope))?;
        Caller.RequireScope(&Scope)?;
        if ArmillaryServerPorts::StableJson::ToVec(&Input)
            .map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))?
            .len()
            > crate::Limits::RequestBytes
        {
            return Err(Fault::New(
                "Request.TooLarge",
                format!(
                    "Gateway request exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::RequestBytes)
                ),
            ));
        }
        if Operation == "Configurations/Publish"
            && let Some(Kind) = Input["Configuration"]["Kind"].as_str()
        {
            ArmillaryServerPorts::Configuration::RefuseRevisions(Kind, &Input["Configuration"])?;
        }
        ValidateDocument(RequestSchema, &Input).map_err(|Error| {
            Fault::New(
                "Request.Invalid",
                if Operation == "Credentials/Write" {
                    "Invalid credential request".into()
                } else {
                    Error
                },
            )
        })?;
        if self.Shutdown.is_cancelled()
            && matches!(
                Operation,
                "Configurations/Publish"
                    | "Billing/Publish"
                    | "Billing/Subscribe"
                    | "Billing/Reestimate"
                    | "Models/Change"
                    | "Catalog/Publish"
                    | "Instances/Probe"
                    | "Credentials/Write"
            )
        {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        let Output = match Operation {
            "Billing/Exchange" | "Billing/Subscribe" => {
                Caller.RequireScope(&Scope::GatewayRead)?;
                json!(
                    self.ExchangeQuote(Decode(Input)?, Operation == "Billing/Subscribe")
                        .await?
                )
            }
            "Billing/Read" => json!(self.Store.BillingSettings().await?),
            "Billing/Publish" => {
                Caller.RequireScope(&Scope::GatewayRead)?;
                if Input["Source"] == "https://exchangerate.fun/" {
                    return Err(Fault::New(
                        "Request.Invalid",
                        "Use automatic subscription for a managed rate",
                    ));
                }
                let Rule: GatewayBillingRule = Decode(Input)?;
                if let Some(Id) = &Rule.InstanceId {
                    self.Configuration.RequireInference(Id).await?;
                }
                json!(self.Store.PublishBilling(Rule).await?)
            }
            "Billing/Review" | "Billing/Reestimate" => {
                Caller.RequireScope(&Scope::GatewayRead)?;
                json!(
                    self.Store
                        .ReviewPricing(Decode(Input)?, Operation == "Billing/Reestimate")
                        .await?
                )
            }
            "PriceBooks/Read" => {
                let Request: GatewayPriceBookRead = Decode(Input)?;
                json!(ArmillaryServerPorts::Gateway::PriceBook::Read(
                    &Request.Provider
                )?)
            }
            "PriceBooks/Quote" => json!(ArmillaryServerPorts::Gateway::PriceBook::Quote(Decode(
                Input
            )?)?),
            "Models/Change" => {
                Caller.RequireScope(&Scope::GatewayRead)?;
                Caller.RequireScope(&Scope::ConfigurationRead)?;
                json!(self.ChangeModel(Caller, Decode(Input)?).await?)
            }
            "Configurations/List" => {
                json!(self.Store.GatewayConfigurations(&Decode(Input)?).await?)
            }
            "Configurations/Read" => {
                let Value: GatewayConfigRead = Decode(Input)?;
                json!(
                    self.Store
                        .GatewayConfiguration(&Value.Kind, &Value.Reference)
                        .await?
                )
            }
            "Configurations/Publish" => {
                let Request: GatewayPublishRequest = Decode(Input)?;
                if let GatewayConfiguration::Prices(Price) = &Request.Configuration {
                    if let Some(Instance) = &Price.Value.Instance {
                        self.Configuration.RequireInference(&Instance.Id).await?;
                    }
                    if let Some(Provider) = &Price.Value.Provider {
                        self.Configuration.RequireInferenceDriver(Provider)?;
                    }
                }
                json!(self.Store.PublishGatewayConfiguration(&Request).await?)
            }
            "Catalog/List" => json!(self.Store.GatewayCatalog(&Decode(Input)?).await?),
            "Catalog/Read" => {
                let Value: GatewayCatalogRead = Decode(Input)?;
                json!({"Kind":Value.Kind,"Value":self.Configuration.Config(&Value.Kind,&Value.Reference.Id,Value.Reference.Revision).await?})
            }
            "Catalog/Publish" => {
                let mut Input = Input;
                if let (Some(Kind), Some(Expected)) = (
                    Input["Configuration"]["Kind"].as_str().map(str::to_owned),
                    Input["ExpectedRevision"].as_u64(),
                ) {
                    crate::Api::AssignInstanceId(
                        &Kind,
                        Expected,
                        &mut Input["Configuration"]["Value"],
                    );
                }
                let Value: GatewayCatalogPublish = Decode(Input)?;
                let Data = json!(Value.Configuration);
                let Kind = Data["Kind"]
                    .as_str()
                    .ok_or_else(|| Fault::New("Gateway.Invalid", "Missing catalog kind"))?;
                let Value = self
                    .Configuration
                    .PublishConfig(Caller, Kind, Value.ExpectedRevision, Data["Value"].clone())
                    .await?;
                json!({"Kind":Kind,"Value":Value})
            }
            "Rosters/List" => {
                let Query: GatewayRosterQuery = Decode(Input)?;
                self.Configuration
                    .Config("Instances", &Query.Instance.Id, Query.Instance.Revision)
                    .await?;
                json!(
                    self.Store
                        .GatewayCatalog(&GatewayCatalogQuery {
                            Kind: "Bindings".into(),
                            Limit: Query.Limit,
                            AfterId: Query.AfterId,
                            Instance: Some(Query.Instance),
                        })
                        .await?
                )
            }
            "Rates/List" => json!(self.Driver.Scheduler().RateReadings(Decode(Input)?)),
            "Instances/Status" => {
                let Value: GatewayInstanceRequest = Decode(Input)?;
                json!(self.GatewayInstanceStatus(&Value.Instance).await?)
            }
            "Health/Read" => {
                let Value: GatewayInstanceRequest = Decode(Input)?;
                json!(self.GatewayInstanceHealth(&Value.Instance).await?)
            }
            "Instances/Probe" => {
                let Value: GatewayInstanceRequest = Decode(Input)?;
                json!(GatewayProbeResult {
                    Observation: self
                        .Probe(&Value.Instance.Id, Value.Instance.Revision)
                        .await?,
                    Instance: Value.Instance,
                })
            }
            "Credentials/Status" => {
                let Value: GatewayCredentialQuery = Decode(Input)?;
                json!(
                    self.Driver
                        .Transport
                        .CredentialStatus(&Value.SecretRef)
                        .await?
                )
            }
            "Credentials/Write" => json!(self.Credentials.Write(&Decode(Input)?).await?),
            "Usage/Query" => json!(self.Accounting.Usage(&Decode(Input)?).await?),
            _ => {
                return Err(Fault::New(
                    "Gateway.OperationNotFound",
                    "Unknown gateway operation",
                ));
            }
        };
        ValidateDocument(ResponseSchema, &Output).map_err(|_| {
            Fault::New(
                "Gateway.ResponseInvalid",
                "Gateway result violates its Protocol contract",
            )
        })?;
        Ok(Output)
    }

    pub async fn GatewayInstanceHealth(&self, Instance: &VersionRef) -> Result<GatewayHealthView> {
        ValidateDocument("VersionRef", &json!(Instance))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        self.Configuration
            .Config("Instances", &Instance.Id, Instance.Revision)
            .await?;
        let Timestamp = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let Health = self.Store.GatewayHealth(Instance, Timestamp).await?;
        let (Successful, Failed) = Health.State.Rates(Timestamp, 60);
        let Probed = Health
            .State
            .ProbedModels
            .as_ref()
            .filter(|Probed| Probed.InstanceRevision == Instance.Revision);
        let Circuit = if !Health.CircuitEnabled || Health.State.OpenUntilMs.is_none() {
            "Closed"
        } else if Health
            .State
            .OpenUntilMs
            .is_some_and(|Until| Until > Timestamp)
        {
            "Open"
        } else {
            "HalfOpen"
        };
        Ok(GatewayHealthView {
            Instance: Instance.clone(),
            ObservedAtUnixMs: Timestamp,
            Health: match Health.Badge.as_str() {
                "Ok" => "Healthy",
                "Degraded" => "Degraded",
                "Broken" => "Unavailable",
                _ => "Unknown",
            }
            .into(),
            Circuit: Circuit.into(),
            CircuitEnabled: Health.CircuitEnabled,
            WindowSeconds: 60,
            Successful,
            Failed,
            CooldownUntilUnixMs: Health.CooldownUntilMs.filter(|Until| *Until > Timestamp),
            LastProbeAtUnixMs: Health.State.LastProbeAtMs,
            LastProbeOk: Health.State.LastProbeOk,
            ProbeInFlight: Health.State.Probe.is_some(),
            ModelDetails: Probed.and_then(|Probed| Probed.Details.clone()),
            Models: Probed.map(|Probed| Probed.Models.clone()),
            ModelsObservedAtUnixMs: Probed.map(|Probed| Probed.AtMs),
            ModelCapabilities: Probed.and_then(|Probed| Probed.Capabilities.clone()),
        })
    }

    pub async fn GatewayInstanceStatus(
        &self,
        Reference: &VersionRef,
    ) -> Result<GatewayInstanceStatus> {
        ValidateDocument("VersionRef", &json!(Reference))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let Body = self
            .Configuration
            .Config("Instances", &Reference.Id, Reference.Revision)
            .await?;
        let Instance: BackendInstance = Decode(Body.clone())?;
        let Implemented = self
            .Configuration
            .Drivers()
            .Items
            .iter()
            .any(|Driver| Driver.Id == Instance.Driver);
        let Credential = if let Some(Key) = &Instance.SecretRef {
            Some(self.Driver.Transport.CredentialStatus(Key).await?)
        } else {
            None
        };
        let Policy = self.Store.GatewayInstancePolicy(&Reference.Id).await?;
        let Enabled = Policy.as_ref().is_none_or(|Policy| Policy.Enabled);
        let Ready = Enabled
            && Implemented
            && self
                .Configuration
                .ValidateConfiguration("Instances", &Body)
                .await
                .is_ok()
            && Credential
                .as_ref()
                .is_none_or(|Credential| Credential.Ready == Some(true));
        let Health = self.GatewayInstanceHealth(Reference).await?;
        Ok(GatewayInstanceStatus {
            Instance: Reference.clone(),
            Implemented,
            Configured: true,
            Enabled,
            Ready,
            Health: Health.Health,
            Verification: "Unverified".into(),
            VerifiedAtUnixMs: None,
            Credential,
            CooldownUntilUnixMs: Health.CooldownUntilUnixMs,
            Circuit: Health.Circuit,
        })
    }
}
