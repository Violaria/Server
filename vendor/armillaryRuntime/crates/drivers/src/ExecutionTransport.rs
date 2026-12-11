//! Client of the execution node's authenticated HTTP contract.
use crate::{BoundedBody, Fault, HttpTransport, Result};
use ArmillaryProtocol::*;
use reqwest::{Method, Url};
use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;
use std::time::Duration;

const RequestTimeout: Duration = Duration::from_secs(5);

pub fn ValidOrigin(Origin: &str) -> bool {
    Url::parse(Origin).is_ok_and(|Url| {
        let Loopback = Url.host().is_some_and(|Host| match Host {
            url::Host::Domain(Name) => Name == "localhost",
            url::Host::Ipv4(Ip) => Ip.is_loopback(),
            url::Host::Ipv6(Ip) => Ip.is_loopback(),
        });
        (Url.scheme() == "https" || Url.scheme() == "http" && Loopback)
            && Url.host().is_some()
            && Url.username().is_empty()
            && Url.password().is_none()
            && Url.origin().ascii_serialization() == Origin
    })
}

pub struct ExecutionTransport(pub Arc<HttpTransport>);

impl ExecutionTransport {
    async fn Send<T: DeserializeOwned>(
        &self,
        Origin: &str,
        SecretRef: &str,
        Operation: &str,
        Id: Option<&str>,
        Payload: Option<serde_json::Value>,
    ) -> Result<T> {
        let Route = HttpRoutes
            .iter()
            .find(|Route| Route.Operation == Operation)
            .expect("Execution route");
        let Method = if Route.Method == "get" {
            Method::GET
        } else {
            Method::POST
        };
        let Path = Id.map_or_else(
            || Route.Path.to_owned(),
            |Id| Route.Path.replace("{executionId}", Id),
        );
        let Endpoint = format!("{Origin}{Path}");
        let Credential = self.0.SecretValue(SecretRef).await?;
        let mut Request = self
            .0
            .ClientFor(&Endpoint)
            .request(Method, Endpoint)
            .timeout(RequestTimeout)
            .header(ProtocolHeader, CurrentProtocolVersion)
            .bearer_auth(Credential);
        if let Some(Payload) = Payload {
            Request = Request.json(&Payload);
        }
        let Response = Request.send().await.map_err(|_| Unavailable())?;
        if !Response.status().is_success() {
            return Err(match Response.status().as_u16() {
                404 => Fault::New("Execution.NotFound", "Node has no matching execution"),
                400 | 401 | 403 | 409 | 413 | 422 | 429 => {
                    Fault::New("Execution.Rejected", "Node refused the execution request")
                }
                _ => Unavailable(),
            });
        }
        let Bytes = BoundedBody(Response, LimitExecutionReceiptBytes as usize)
            .await
            .map_err(|_| {
                Fault::New(
                    "Execution.Response",
                    "Node returned an incomplete or excessive response",
                )
            })?;
        let Value = serde_json::from_slice(&Bytes).map_err(|_| Invalid())?;
        let Schema = Route.Response.expect("Execution response schema");
        ArmillaryProtocol::ValidateDocument(Schema, &Value).map_err(|_| Invalid())?;
        serde_json::from_value(Value).map_err(|_| Invalid())
    }

    pub async fn Prepare(
        &self,
        Origin: &str,
        SecretRef: &str,
        Draft: &ExecutionDraft,
    ) -> Result<ExecutionPreparation> {
        self.Send(
            Origin,
            SecretRef,
            "PrepareExecution",
            None,
            Some(Body(Draft)?),
        )
        .await
    }

    pub async fn Submit(
        &self,
        Origin: &str,
        SecretRef: &str,
        Ticket: &ExecutionTicket,
    ) -> Result<ExecutionView> {
        self.Send(
            Origin,
            SecretRef,
            "AcceptExecution",
            None,
            Some(Body(Ticket)?),
        )
        .await
    }

    pub async fn Get(&self, Origin: &str, SecretRef: &str, Id: &str) -> Result<ExecutionView> {
        self.Send(Origin, SecretRef, "GetExecution", Some(Id), None)
            .await
    }

    pub async fn Renew(&self, Origin: &str, SecretRef: &str, Id: &str) -> Result<ExecutionView> {
        self.Send(Origin, SecretRef, "RenewExecution", Some(Id), None)
            .await
    }

    pub async fn Cancel(&self, Origin: &str, SecretRef: &str, Id: &str) -> Result<ExecutionView> {
        self.Send(Origin, SecretRef, "CancelExecution", Some(Id), None)
            .await
    }
}

fn Body(Value: &impl Serialize) -> Result<serde_json::Value> {
    serde_json::to_value(Value)
        .map_err(|_| Fault::New("Request.Invalid", "Could not encode execution request"))
}
fn Unavailable() -> Fault {
    Fault::New(
        "Execution.Unavailable",
        "Execution node did not confirm the request",
    )
}
fn Invalid() -> Fault {
    Fault::New(
        "Execution.Response",
        "Execution node returned an invalid receipt",
    )
}
