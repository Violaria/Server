//! Native ComfyUI rendering and job-scoped controls.
use crate::{HttpTransport, boundedBody};
use armillaryCore::{CapabilityDriver, CapabilityOutput, Fault, Result, SessionContext, digest};
use armillaryProtocol::{BackendInstance, DriverManifest, ResolvedCapability, SideEffect};
use reqwest::{Method, Response};
use serde_json::{Value, json};
use std::time::Duration;

const DRIVER: &str = "ComfyUI";
const CAPABILITY: &str = "image.render";
const NATIVE_TIMEOUT: Duration = Duration::from_secs(10);

pub struct ComfyUi(pub std::sync::Arc<HttpTransport>);

fn invalid() -> Fault {
    Fault::new(
        "render.configuration",
        "ComfyUI needs a bounded pinned graph and input/output nodes",
    )
}

fn field<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .ok_or_else(invalid)
}

fn template(config: &Value) -> Result<(&Value, &str, &str)> {
    let graph = &config["graph"];
    if graph
        .as_object()
        .is_none_or(|nodes| nodes.is_empty() || nodes.len() > 200)
        || armillaryCore::stableJson::toVec(graph)
            .map_err(|_| invalid())?
            .len()
            > 49152
    {
        return Err(invalid());
    }
    let input = field(config, "promptNode")?;
    let output = field(config, "outputNode")?;
    if graph[input]["inputs"]["prompt"].as_str().is_none()
        || graph[output]["class_type"] != "SaveImage"
        || graph[output]["inputs"].as_object().is_none()
    {
        return Err(invalid());
    }
    Ok((graph, input, output))
}

impl ComfyUi {
    pub fn requestBody(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        id: &str,
    ) -> Result<Value> {
        self.validate(resolved)?;
        let (graph, promptNode, outputNode) = template(&resolved.binding.parameters)?;
        let prompt = input["prompt"]
            .as_str()
            .filter(|prompt| !prompt.trim().is_empty() && prompt.chars().count() <= 4096)
            .ok_or_else(|| {
                Fault::new(
                    "render.prompt",
                    "Rendering requires a prompt of at most 4096 characters",
                )
            })?;
        let mut graph = graph.clone();
        graph[promptNode]["inputs"]["prompt"] = json!(prompt);
        graph[outputNode]["inputs"]["filename_prefix"] = json!(format!("armillary/{id}"));
        Ok(json!({"prompt":graph,"prompt_id":id,"client_id":id}))
    }

    async fn send(
        &self,
        instance: &BackendInstance,
        method: Method,
        path: &str,
        body: Option<&Value>,
        query: &[(&str, &str)],
    ) -> Result<Response> {
        let url = format!("{}/{}", instance.endpoint.trim_end_matches('/'), path);
        let mut request = self
            .0
            .clientFor(&url)
            .request(method, url)
            .timeout(NATIVE_TIMEOUT)
            .query(query);
        if let Some(secret) = self.0.secret(instance).await? {
            request = request.bearer_auth(secret);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        request
            .send()
            .await
            .map_err(|_| Fault::new("render.unavailable", "ComfyUI did not confirm the request"))
    }

    pub async fn submit(
        &self,
        resolved: &ResolvedCapability,
        id: &str,
        body: &Value,
    ) -> Result<()> {
        let response = self
            .send(&resolved.instance, Method::POST, "prompt", Some(body), &[])
            .await?;
        if response.status().as_u16() == 400 {
            return Err(Fault::new(
                "render.rejected",
                "ComfyUI rejected the approved graph",
            ));
        }
        let receipt = checkedJson(response).await?;
        if receipt["prompt_id"] != id {
            return Err(Fault::new(
                "render.identity",
                "ComfyUI returned a different submission identity",
            ));
        }
        Ok(())
    }

    pub async fn status(&self, resolved: &ResolvedCapability, id: &str) -> Result<Value> {
        let response = self
            .send(
                &resolved.instance,
                Method::GET,
                &format!("api/jobs/{id}"),
                None,
                &[],
            )
            .await?;
        if response.status().as_u16() == 404 {
            return Err(Fault::new(
                "render.unknown",
                "ComfyUI has no record of the bound rendering identity",
            ));
        }
        let value = checkedJson(response).await?;
        if value["id"] != id {
            return Err(Fault::new(
                "render.identity",
                "ComfyUI returned a different rendering identity",
            ));
        }
        Ok(value)
    }

    pub async fn cancel(&self, resolved: &ResolvedCapability, id: &str) -> Result<bool> {
        let reply = self
            .send(
                &resolved.instance,
                Method::POST,
                &format!("api/jobs/{id}/cancel"),
                None,
                &[],
            )
            .await?;
        checkedJson(reply).await?["cancelled"]
            .as_bool()
            .ok_or_else(|| {
                Fault::new(
                    "render.cancel",
                    "ComfyUI did not confirm the scoped cancellation",
                )
            })
    }

    pub async fn image(
        &self,
        resolved: &ResolvedCapability,
        id: &str,
        item: &Value,
    ) -> Result<Vec<u8>> {
        let filename = field(item, "filename")?;
        if filename.contains(['/', '\\'])
            || !filename.starts_with(&format!("{id}_"))
            || item["subfolder"] != "armillary"
            || item["type"] != "output"
        {
            return Err(Fault::new(
                "render.output",
                "ComfyUI output does not belong to this rendering identity",
            ));
        }
        let response = self
            .send(
                &resolved.instance,
                Method::GET,
                "view",
                None,
                &[
                    ("filename", filename),
                    ("subfolder", "armillary"),
                    ("type", "output"),
                ],
            )
            .await?;
        if !response.status().is_success() {
            return Err(Fault::new(
                "render.output",
                "ComfyUI output could not be retrieved",
            ));
        }
        boundedBody(response, resolved.binding.maxOutputBytes as usize).await
    }
}

async fn checkedJson(response: Response) -> Result<Value> {
    if !response.status().is_success() {
        return Err(Fault::new(
            "render.http",
            "ComfyUI returned an unexpected status",
        ));
    }
    serde_json::from_slice(&boundedBody(response, 1_048_576).await?)
        .map_err(|_| Fault::new("render.protocol", "ComfyUI returned invalid JSON"))
}

#[async_trait::async_trait]
impl CapabilityDriver for ComfyUi {
    fn manifest(&self) -> DriverManifest {
        DriverManifest {
            promptCacheSeconds: None,
            nativeTools: None,
            id: DRIVER.into(),
            family: Some("comfyUi".into()),
            version: "1.0.0".into(),
            protocol: DRIVER.into(),
            capabilities: vec![CAPABILITY.into()],
            modelRecipes: None,
            instanceParametersSchema: Some(crate::configuration::instanceParameters(&[])),
            modelParametersSchema: None,
            remoteCancellation: true,
        }
    }
    fn implementationDigest(&self) -> String {
        digest(b"ComfyUI:boundGraph")
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if instance.driver != DRIVER {
            return Err(invalid());
        }
        self.0.validateInstance(instance, &[])
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.validateInstance(instance)?;
        let response = self
            .send(instance, Method::GET, "api/jobs", None, &[("limit", "1")])
            .await?;
        checkedJson(response).await?;
        Ok(json!({"ready":true}))
    }
    fn validate(&self, resolved: &ResolvedCapability) -> Result<()> {
        self.validateInstance(&resolved.instance)?;
        let capability = &resolved.capability;
        if capability.id != CAPABILITY
            || capability.version != "1.0.0"
            || capability.streaming
            || capability.sideEffect != SideEffect::Reconcile
        {
            return Err(invalid());
        }
        template(&resolved.binding.parameters)?;
        Ok(())
    }
    fn jobOnly(&self) -> bool {
        true
    }
    async fn invoke(
        &self,
        _context: &SessionContext,
        _binding: &ResolvedCapability,
        _callId: &str,
        _input: &Value,
    ) -> Result<CapabilityOutput> {
        Err(Fault::new(
            "capability.jobRequired",
            "ComfyUI rendering requires an approved Job",
        ))
    }
}
