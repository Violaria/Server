//! Shared embedded/HTTP management boundary. Transport owns remote authentication.
//! These operations cannot dispatch arbitrary inference or edit accepted ledger facts.
use crate::*;
use ArmillaryCore::Gateway::{
    GatewayConfigurationStore, Dispatch::ModelDispatch, Ledger::GatewayLedger,
};

fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|error| Fault::new("request.invalid", error.to_string()))
}

impl Host {
    pub async fn resourceObservations(&self) -> Vec<ResourceGroupObservation> {
        self.driver
            .scheduler()
            .observe()
            .await
            .into_iter()
            .map(|group| ResourceGroupObservation {
                name: group.name,
                capacity: group.capacity,
                available: group.available,
                queued: group.queued,
            })
            .collect()
    }

    pub async fn gatewayOperation(
        &self,
        caller: &Caller,
        operation: &str,
        input: Value,
    ) -> Result<Value> {
        let (_, requestSchema, responseSchema, operationId) = GatewayOperations
            .iter()
            .find(|(path, ..)| *path == operation)
            .ok_or_else(|| Fault::new("gateway.operationNotFound", "Unknown gateway operation"))?;
        let scope = HttpRoutes
            .iter()
            .find(|route| route.operation == *operationId)
            .and_then(|route| route.scope)
            .ok_or_else(|| {
                Fault::new(
                    "gateway.operationNotFound",
                    "Missing gateway operation scope",
                )
            })?;
        let scope: Scope = decode(json!(scope))?;
        caller.requireScope(&scope)?;
        if ArmillaryCore::StableJson::toVec(&input)
            .map_err(|error| Fault::new("request.invalid", error.to_string()))?
            .len()
            > crate::Limits::REQUEST_BYTES
        {
            return Err(Fault::new(
                "request.tooLarge",
                format!(
                    "Gateway request exceeds {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::REQUEST_BYTES)
                ),
            ));
        }
        ValidateDocument(requestSchema, &input).map_err(|error| {
            Fault::new(
                "request.invalid",
                if operation == "credentials/write" {
                    "Invalid credential request".into()
                } else {
                    error
                },
            )
        })?;
        if self.shutdown.is_cancelled()
            && matches!(
                operation,
                "configurations/publish"
                    | "catalog/publish"
                    | "instances/probe"
                    | "credentials/write"
            )
        {
            return Err(Fault::new("server.stopping", "Host is stopping"));
        }
        let output = match operation {
            "configurations/list" => {
                json!(self.store.gatewayConfigurations(&decode(input)?).await?)
            }
            "configurations/read" => {
                let value: GatewayConfigRead = decode(input)?;
                json!(
                    self.store
                        .gatewayConfiguration(&value.kind, &value.reference)
                        .await?
                )
            }
            "configurations/publish" => json!(
                self.store
                    .publishGatewayConfiguration(&decode(input)?)
                    .await?
            ),
            "catalog/list" => json!(self.store.gatewayCatalog(&decode(input)?).await?),
            "catalog/read" => {
                let value: GatewayCatalogRead = decode(input)?;
                json!({"kind":value.kind,"value":self.config(&value.kind,&value.reference.id,value.reference.revision).await?})
            }
            "catalog/publish" => {
                let value: GatewayCatalogPublish = decode(input)?;
                let data = json!(value.configuration);
                let kind = data["kind"]
                    .as_str()
                    .ok_or_else(|| Fault::new("gateway.invalid", "Missing catalog kind"))?;
                let value = self
                    .publishConfig(caller, kind, value.expectedRevision, data["value"].clone())
                    .await?;
                json!({"kind":kind,"value":value})
            }
            "rosters/list" => {
                let query: GatewayRosterQuery = decode(input)?;
                self.config("instances", &query.instance.id, query.instance.revision)
                    .await?;
                json!(
                    self.store
                        .gatewayCatalog(&GatewayCatalogQuery {
                            kind: "bindings".into(),
                            limit: query.limit,
                            afterId: query.afterId,
                            instance: Some(query.instance),
                        })
                        .await?
                )
            }
            "instances/status" => {
                let value: GatewayInstanceRequest = decode(input)?;
                json!(self.gatewayInstanceStatus(&value.instance).await?)
            }
            "health/read" => {
                let value: GatewayInstanceRequest = decode(input)?;
                json!(self.gatewayInstanceHealth(&value.instance).await?)
            }
            "instances/probe" => {
                let value: GatewayInstanceRequest = decode(input)?;
                json!(GatewayProbeResult {
                    observation: self
                        .probe(&value.instance.id, value.instance.revision)
                        .await?,
                    instance: value.instance,
                })
            }
            "credentials/status" => {
                let value: GatewayCredentialQuery = decode(input)?;
                json!(
                    self.driver
                        .transport
                        .credentialStatus(&value.secretRef)
                        .await?
                )
            }
            "credentials/write" => json!(self.credentials.write(&decode(input)?).await?),
            "usage/query" => json!(self.store.gatewayUsage(&decode(input)?).await?),
            _ => {
                return Err(Fault::new(
                    "gateway.operationNotFound",
                    "Unknown gateway operation",
                ));
            }
        };
        ValidateDocument(responseSchema, &output).map_err(|_| {
            Fault::new(
                "gateway.responseInvalid",
                "Gateway result violates its Protocol contract",
            )
        })?;
        Ok(output)
    }

    pub async fn gatewayInstanceHealth(&self, instance: &VersionRef) -> Result<GatewayHealthView> {
        ValidateDocument("VersionRef", &json!(instance))
            .map_err(|error| Fault::new("request.invalid", error))?;
        self.config("instances", &instance.id, instance.revision)
            .await?;
        let timestamp = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let health = self.store.gatewayHealth(instance, timestamp).await?;
        let (successful, failed) = health.state.rates(timestamp, 60);
        let probed = health
            .state
            .probedModels
            .as_ref()
            .filter(|probed| probed.instanceRevision == instance.revision);
        let circuit = if !health.circuitEnabled || health.state.openUntilMs.is_none() {
            "closed"
        } else if health
            .state
            .openUntilMs
            .is_some_and(|until| until > timestamp)
        {
            "open"
        } else {
            "halfOpen"
        };
        Ok(GatewayHealthView {
            instance: instance.clone(),
            observedAtUnixMs: timestamp,
            health: match health.badge.as_str() {
                "ok" => "healthy",
                "degraded" => "degraded",
                "broken" => "unavailable",
                _ => "unknown",
            }
            .into(),
            circuit: circuit.into(),
            circuitEnabled: health.circuitEnabled,
            windowSeconds: 60,
            successful,
            failed,
            cooldownUntilUnixMs: health.cooldownUntilMs.filter(|until| *until > timestamp),
            lastProbeAtUnixMs: health.state.lastProbeAtMs,
            lastProbeOk: health.state.lastProbeOk,
            probeInFlight: health.state.probe.is_some(),
            modelDetails: probed.and_then(|probed| probed.details.clone()),
            models: probed.map(|probed| probed.models.clone()),
            modelsObservedAtUnixMs: probed.map(|probed| probed.atMs),
            modelCapabilities: probed.and_then(|probed| probed.capabilities.clone()),
        })
    }

    pub async fn gatewayInstanceStatus(
        &self,
        reference: &VersionRef,
    ) -> Result<GatewayInstanceStatus> {
        ValidateDocument("VersionRef", &json!(reference))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let body = self
            .config("instances", &reference.id, reference.revision)
            .await?;
        let instance: BackendInstance = decode(body.clone())?;
        let implemented = self
            .drivers()
            .items
            .iter()
            .any(|driver| driver.id == instance.driver);
        let credential = if let Some(key) = &instance.secretRef {
            Some(self.driver.transport.credentialStatus(key).await?)
        } else {
            None
        };
        let policy = self.store.gatewayInstancePolicy(reference).await?;
        let enabled = policy.as_ref().is_none_or(|policy| policy.enabled);
        let ready = enabled
            && implemented
            && self.validateConfiguration("instances", &body).await.is_ok()
            && credential
                .as_ref()
                .is_none_or(|credential| credential.ready == Some(true));
        let health = self.gatewayInstanceHealth(reference).await?;
        Ok(GatewayInstanceStatus {
            instance: reference.clone(),
            implemented,
            configured: true,
            enabled,
            ready,
            health: health.health,
            verification: "unverified".into(),
            verifiedAtUnixMs: None,
            credential,
            cooldownUntilUnixMs: health.cooldownUntilUnixMs,
            circuit: health.circuit,
        })
    }
}
