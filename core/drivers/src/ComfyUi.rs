//! Native ComfyUI rendering and job-scoped controls.
use crate::{BoundedBody, HttpTransport};
use ArmillaryProtocol::{BackendInstance, DriverManifest, ResolvedCapability, SideEffect};
use ArmillaryServerPorts::{
    CapabilityDriver, CapabilityOutput, Digest, Fault, Result, SessionContext,
};
use reqwest::{Method, Response};
use serde_json::{Value, json};
use std::time::Duration;

const Driver: &str = "ComfyUI";
const RenderCapability: &str = "Image.Render";
const NativeTimeout: Duration = Duration::from_secs(10);

pub struct ComfyUi(pub std::sync::Arc<HttpTransport>);

fn Invalid() -> Fault {
    Fault::New(
        "Render.Configuration",
        "ComfyUI needs a bounded pinned graph and input/output nodes",
    )
}

fn Field<'a>(Value: &'a Value, Key: &str) -> Result<&'a str> {
    Value[Key]
        .as_str()
        .filter(|Value| !Value.is_empty() && Value.len() <= 128)
        .ok_or_else(Invalid)
}

fn Template(Config: &Value) -> Result<(&Value, &str, &str)> {
    let Graph = &Config["Graph"];
    if Graph
        .as_object()
        .is_none_or(|Nodes| Nodes.is_empty() || Nodes.len() > 200)
        || ArmillaryServerPorts::StableJson::ToVec(Graph)
            .map_err(|_| Invalid())?
            .len()
            > 49152
    {
        return Err(Invalid());
    }
    let Input = Field(Config, "PromptNode")?;
    let Output = Field(Config, "OutputNode")?;
    if Graph[Input]["inputs"]["prompt"].as_str().is_none()
        || Graph[Output]["class_type"] != "SaveImage"
        || Graph[Output]["inputs"].as_object().is_none()
    {
        return Err(Invalid());
    }
    Ok((Graph, Input, Output))
}

impl ComfyUi {
    pub fn RequestBody(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Id: &str,
    ) -> Result<Value> {
        self.Validate(Resolved)?;
        let (Graph, PromptNode, OutputNode) = Template(&Resolved.Binding.Parameters)?;
        let Prompt = Input["Prompt"]
            .as_str()
            .filter(|Prompt| !Prompt.trim().is_empty() && Prompt.chars().count() <= 4096)
            .ok_or_else(|| {
                Fault::New(
                    "Render.Prompt",
                    "Rendering requires a prompt of at most 4096 characters",
                )
            })?;
        let mut Graph = Graph.clone();
        Graph[PromptNode]["inputs"]["prompt"] = json!(Prompt);
        Graph[OutputNode]["inputs"]["filename_prefix"] = json!(format!("armillary/{Id}"));
        Ok(json!({"prompt":Graph,"prompt_id":Id,"client_id":Id}))
    }

    async fn Send(
        &self,
        Instance: &BackendInstance,
        Method: Method,
        Path: &str,
        Body: Option<&Value>,
        Query: &[(&str, &str)],
    ) -> Result<Response> {
        let Url = format!("{}/{}", Instance.Endpoint.trim_end_matches('/'), Path);
        let mut Request = self
            .0
            .ClientFor(&Url)
            .request(Method, Url)
            .timeout(NativeTimeout)
            .query(Query);
        if let Some(Secret) = self.0.Secret(Instance).await? {
            Request = Request.bearer_auth(Secret);
        }
        if let Some(Body) = Body {
            Request = Request.json(Body);
        }
        Request
            .send()
            .await
            .map_err(|_| Fault::New("Render.Unavailable", "ComfyUI did not confirm the request"))
    }

    pub async fn Submit(
        &self,
        Resolved: &ResolvedCapability,
        Id: &str,
        Body: &Value,
    ) -> Result<()> {
        let Response = self
            .Send(&Resolved.Instance, Method::POST, "prompt", Some(Body), &[])
            .await?;
        if Response.status().as_u16() == 400 {
            return Err(Fault::New(
                "Render.Rejected",
                "ComfyUI rejected the approved graph",
            ));
        }
        let Receipt = CheckedJson(Response).await?;
        if Receipt["prompt_id"] != Id {
            return Err(Fault::New(
                "Render.Identity",
                "ComfyUI returned a different submission identity",
            ));
        }
        Ok(())
    }

    pub async fn Status(&self, Resolved: &ResolvedCapability, Id: &str) -> Result<Value> {
        let Response = self
            .Send(
                &Resolved.Instance,
                Method::GET,
                &format!("api/jobs/{Id}"),
                None,
                &[],
            )
            .await?;
        if Response.status().as_u16() == 404 {
            return Err(Fault::New(
                "Render.Unknown",
                "ComfyUI has no record of the bound rendering identity",
            ));
        }
        let Value = CheckedJson(Response).await?;
        if Value["id"] != Id {
            return Err(Fault::New(
                "Render.Identity",
                "ComfyUI returned a different rendering identity",
            ));
        }
        Ok(Value)
    }

    pub async fn Cancel(&self, Resolved: &ResolvedCapability, Id: &str) -> Result<bool> {
        let Reply = self
            .Send(
                &Resolved.Instance,
                Method::POST,
                &format!("api/jobs/{Id}/cancel"),
                None,
                &[],
            )
            .await?;
        CheckedJson(Reply).await?["cancelled"]
            .as_bool()
            .ok_or_else(|| {
                Fault::New(
                    "Render.Cancel",
                    "ComfyUI did not confirm the scoped cancellation",
                )
            })
    }

    pub async fn Image(
        &self,
        Resolved: &ResolvedCapability,
        Id: &str,
        Item: &Value,
    ) -> Result<Vec<u8>> {
        let Filename = Field(Item, "filename")?;
        if Filename.contains(['/', '\\'])
            || !Filename.starts_with(&format!("{Id}_"))
            || Item["subfolder"] != "armillary"
            || Item["type"] != "output"
        {
            return Err(Fault::New(
                "Render.Output",
                "ComfyUI output does not belong to this rendering identity",
            ));
        }
        let Response = self
            .Send(
                &Resolved.Instance,
                Method::GET,
                "view",
                None,
                &[
                    ("filename", Filename),
                    ("subfolder", "armillary"),
                    ("type", "output"),
                ],
            )
            .await?;
        if !Response.status().is_success() {
            return Err(Fault::New(
                "Render.Output",
                "ComfyUI output could not be retrieved",
            ));
        }
        BoundedBody(Response, Resolved.Binding.MaxOutputBytes as usize).await
    }
}

async fn CheckedJson(Response: Response) -> Result<Value> {
    if !Response.status().is_success() {
        return Err(Fault::New(
            "Render.Http",
            "ComfyUI returned an unexpected status",
        ));
    }
    serde_json::from_slice(&BoundedBody(Response, 1_048_576).await?)
        .map_err(|_| Fault::New("Render.Protocol", "ComfyUI returned invalid JSON"))
}

#[async_trait::async_trait]
impl CapabilityDriver for ComfyUi {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            PromptCacheSeconds: None,
            NativeTools: None,
            Id: Driver.into(),
            Family: Some("ComfyUI".into()),
            Version: "1.0.0".into(),
            Protocol: Driver.into(),
            Capabilities: vec![RenderCapability.into()],
            ModelRecipes: None,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
            RemoteCancellation: true,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(b"ComfyUI:boundGraph")
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != Driver {
            return Err(Invalid());
        }
        self.0.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        let Response = self
            .Send(Instance, Method::GET, "api/jobs", None, &[("limit", "1")])
            .await?;
        CheckedJson(Response).await?;
        Ok(json!({"Ready":true}))
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        let Capability = &Resolved.Capability;
        if Capability.Id != RenderCapability
            || Capability.Version != "1.0.0"
            || Capability.Streaming
            || Capability.SideEffect != SideEffect::Reconcile
        {
            return Err(Invalid());
        }
        Template(&Resolved.Binding.Parameters)?;
        Ok(())
    }
    fn JobOnly(&self) -> bool {
        true
    }
    async fn Invoke(
        &self,
        _Context: &SessionContext,
        _Binding: &ResolvedCapability,
        _CallId: &str,
        _Input: &Value,
    ) -> Result<CapabilityOutput> {
        Err(Fault::New(
            "Capability.JobRequired",
            "ComfyUI rendering requires an approved Job",
        ))
    }
}
