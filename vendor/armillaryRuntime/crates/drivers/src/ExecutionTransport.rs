//! Client of the execution node's authenticated HTTP contract.
use crate::{Fault, HttpTransport, Result, boundedBody};
use ArmillaryProtocol::*;
use reqwest::{Method, Url};
use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;
use std::time::Duration;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

pub fn validOrigin(origin: &str) -> bool {
    Url::parse(origin).is_ok_and(|url| {
        let loopback = url.host().is_some_and(|host| match host {
            url::Host::Domain(name) => name == "localhost",
            url::Host::Ipv4(ip) => ip.is_loopback(),
            url::Host::Ipv6(ip) => ip.is_loopback(),
        });
        (url.scheme() == "https" || url.scheme() == "http" && loopback)
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.origin().ascii_serialization() == origin
    })
}

pub struct ExecutionTransport(pub Arc<HttpTransport>);

impl ExecutionTransport {
    async fn send<T: DeserializeOwned>(
        &self,
        origin: &str,
        secretRef: &str,
        operation: &str,
        id: Option<&str>,
        payload: Option<serde_json::Value>,
    ) -> Result<T> {
        let route = HttpRoutes
            .iter()
            .find(|route| route.operation == operation)
            .expect("Execution route");
        let method = if route.method == "get" {
            Method::GET
        } else {
            Method::POST
        };
        let path = id.map_or_else(
            || route.path.to_owned(),
            |id| route.path.replace("{executionId}", id),
        );
        let endpoint = format!("{origin}{path}");
        let credential = self.0.secretValue(secretRef).await?;
        let mut request = self
            .0
            .clientFor(&endpoint)
            .request(method, endpoint)
            .timeout(REQUEST_TIMEOUT)
            .header(ProtocolHeader, CurrentProtocolVersion)
            .bearer_auth(credential);
        if let Some(payload) = payload {
            request = request.json(&payload);
        }
        let response = request.send().await.map_err(|_| unavailable())?;
        if !response.status().is_success() {
            return Err(match response.status().as_u16() {
                404 => Fault::new("execution.notFound", "Node has no matching execution"),
                400 | 401 | 403 | 409 | 413 | 422 | 429 => {
                    Fault::new("execution.rejected", "Node refused the execution request")
                }
                _ => unavailable(),
            });
        }
        let bytes = boundedBody(response, LimitExecutionReceiptBytes as usize)
            .await
            .map_err(|_| {
                Fault::new(
                    "execution.response",
                    "Node returned an incomplete or excessive response",
                )
            })?;
        let value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        let schema = route.response.expect("Execution response schema");
        ArmillaryProtocol::ValidateDocument(schema, &value).map_err(|_| invalid())?;
        serde_json::from_value(value).map_err(|_| invalid())
    }

    pub async fn prepare(
        &self,
        origin: &str,
        secretRef: &str,
        draft: &ExecutionDraft,
    ) -> Result<ExecutionPreparation> {
        self.send(
            origin,
            secretRef,
            "prepareExecution",
            None,
            Some(body(draft)?),
        )
        .await
    }

    pub async fn submit(
        &self,
        origin: &str,
        secretRef: &str,
        ticket: &ExecutionTicket,
    ) -> Result<ExecutionView> {
        self.send(
            origin,
            secretRef,
            "acceptExecution",
            None,
            Some(body(ticket)?),
        )
        .await
    }

    pub async fn get(&self, origin: &str, secretRef: &str, id: &str) -> Result<ExecutionView> {
        self.send(origin, secretRef, "getExecution", Some(id), None)
            .await
    }

    pub async fn renew(&self, origin: &str, secretRef: &str, id: &str) -> Result<ExecutionView> {
        self.send(origin, secretRef, "renewExecution", Some(id), None)
            .await
    }

    pub async fn cancel(&self, origin: &str, secretRef: &str, id: &str) -> Result<ExecutionView> {
        self.send(origin, secretRef, "cancelExecution", Some(id), None)
            .await
    }
}

fn body(value: &impl Serialize) -> Result<serde_json::Value> {
    serde_json::to_value(value)
        .map_err(|_| Fault::new("request.invalid", "Could not encode execution request"))
}
fn unavailable() -> Fault {
    Fault::new(
        "execution.unavailable",
        "Execution node did not confirm the request",
    )
}
fn invalid() -> Fault {
    Fault::new(
        "execution.response",
        "Execution node returned an invalid receipt",
    )
}
