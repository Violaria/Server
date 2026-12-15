//! Tensor.Infer over the Triton HTTP binary extension.
use super::*;
use ArmillaryProtocol::{
    GatewayUsage, GatewayUsageProvenance, GatewayUsageQuantity, LimitArtifactBytes, TensorContract,
    TensorInput,
};
use ArmillaryServerPorts::{
    Gateway::Ledger::{CostBound, QuotaBound},
    SessionContext, SessionMediaPort,
};
use std::collections::BTreeMap;
mod Wire;
const Capability: &str = "Tensor.Infer";
const SplitHeader: &str = "Inference-Header-Content-Length";
const HeaderLimit: usize = 128 * 1024;
const BodyLimit: usize = LimitArtifactBytes as usize;
pub struct Triton {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
}

fn ModelName(Model: &str) -> Result<&str> {
    if Model.is_empty()
        || Model.len() > 256
        || matches!(Model, "." | "..")
        || Model.contains(['/', '\\'])
        || Model.chars().any(char::is_control)
    {
        return Err(Fault::New(
            "Tensor.Contract",
            "Expected a Triton model name",
        ));
    }
    Ok(Model)
}
fn Endpoint(Instance: &BackendInstance, Segments: &[&str]) -> Result<reqwest::Url> {
    let mut Url = reqwest::Url::parse(&Instance.Endpoint)
        .map_err(|_| Fault::New("Instance.Endpoint", "Invalid Triton endpoint"))?;
    let NeedsVersion = !Url.path().trim_end_matches('/').ends_with("/v2");
    {
        let mut Path = Url
            .path_segments_mut()
            .map_err(|_| Fault::New("Instance.Endpoint", "Invalid Triton endpoint"))?;
        Path.pop_if_empty();
        if NeedsVersion {
            Path.push("v2");
        }
        Path.extend(Segments);
    }
    Ok(Url)
}

impl Triton {
    async fn Send(
        &self,
        Instance: &BackendInstance,
        mut Request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response> {
        if let Some(Secret) = self.Transport.Secret(Instance).await? {
            Request = Request.bearer_auth(Secret);
        }
        let Response = Request.send().await.map_err(|Error| {
            crate::Transport::RequestFailure(
                Error,
                "Capability.Unavailable",
                "Triton is unavailable",
            )
        })?;
        if !Response.status().is_success() {
            return Err(crate::Transport::ResponseFailure(
                &Response,
                &[400, 401, 403, 404, 429],
                "Capability.Unavailable",
                "Triton refused the request",
            ));
        }
        Ok(Response)
    }
    async fn Json(
        &self,
        Instance: &BackendInstance,
        Request: reqwest::RequestBuilder,
    ) -> Result<Value> {
        let Body = BoundedBody(self.Send(Instance, Request).await?, HeaderLimit).await?;
        serde_json::from_slice(&Body)
            .map_err(|_| Fault::New("Tensor.Metadata", "Invalid Triton metadata"))
    }
    async fn Read(&self, Session: &str, Input: &TensorInput) -> Result<Vec<Vec<u8>>> {
        let mut Left = BodyLimit;
        let mut Parts = Vec::new();
        for T in &Input.Inputs {
            let (Reference, Bytes) = self.Artifacts.Read(Session, &T.ArtifactId, Left).await?;
            if Reference.Metadata["Kind"] != "Tensor"
                || Reference.MediaType != "application/octet-stream"
            {
                return Err(Fault::New("Tensor.Input", "Expected a tensor artifact")
                    .Param("Name", T.Name.clone()));
            }
            Wire::Bytes(T, &Bytes)?;
            Left = Left.checked_sub(Bytes.len()).ok_or_else(|| {
                Fault::New(
                    "Capability.InputLimit",
                    "Combined tensor size exceeds the artifact limit",
                )
            })?;
            Parts.push(Bytes);
        }
        Ok(Parts)
    }
}
#[async_trait::async_trait]
impl CapabilityDriver for Triton {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            Id: "Triton".into(),
            Family: Some("Triton".into()),
            Protocol: "Triton".into(),
            Version: "1.0.0".into(),
            Capabilities: vec![Capability.into()],
            RemoteCancellation: false,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            PromptCacheSeconds: None,
            NativeTools: None,
            ModelRecipes: None,
            ModelParametersSchema: None,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(b"Triton:binary:v1")
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != "Triton" {
            return Err(Fault::New("Driver.Missing", "Expected a Triton instance"));
        }
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        let Client = self.Transport.ClientFor(&Instance.Endpoint);
        self.Send(
            Instance,
            Client.get(Endpoint(Instance, &["health", "ready"])?),
        )
        .await?;
        let Index = self
            .Json(
                Instance,
                Client
                    .post(Endpoint(Instance, &["repository", "index"])?)
                    .json(&json!({"ready":true})),
            )
            .await?;
        let Items = Index
            .as_array()
            .filter(|V| V.len() <= 256)
            .ok_or_else(|| Fault::New("Tensor.Metadata", "Invalid Triton repository index"))?;
        let mut Details = BTreeMap::new();
        for Item in Items {
            if Item.get("state").is_some_and(|S| S != "READY") {
                continue;
            }
            let Name = ModelName(
                Item["name"]
                    .as_str()
                    .ok_or_else(|| Fault::New("Tensor.Metadata", "Missing Triton model name"))?,
            )?;
            if Details.contains_key(Name) {
                continue;
            }
            let Metadata = self
                .Json(Instance, Client.get(Endpoint(Instance, &["models", Name])?))
                .await?;
            let Contract = Wire::Metadata(&Metadata, Name)?;
            Details.insert(Name, json!({"Capabilities":[Capability],"Tensor":Contract}));
        }
        Ok(
            json!({"Driver":"Triton","Reachable":true,"Models":Details.keys().collect::<Vec<_>>(),"ModelDetails":Details}),
        )
    }
    fn Validate(&self, R: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&R.Instance)?;
        if R.Capability.Id != Capability
            || R.Capability.Revision != 1
            || R.Capability.Version != "1.0.0"
            || R.Capability.Streaming
            || R.Capability.SideEffect != SideEffect::None
        {
            return Err(Fault::New(
                "Capability.Unsupported",
                "Expected Tensor.Infer version 1",
            ));
        }
        ModelName(R.Binding.Model.as_deref().unwrap_or(""))?;
        Wire::Contract(&R.Binding.Parameters["Contract"])?;
        Ok(())
    }
    fn Preflight(&self, R: &ResolvedCapability, Value: &Value) -> Result<String> {
        self.Validate(R)?;
        Wire::Check(
            &Wire::Contract(&R.Binding.Parameters["Contract"])?,
            &Wire::Input(Value)?,
        )?;
        Ok(ArmillaryServerPorts::StableJson::Digest(
            &json!({"Endpoint":R.Instance.Endpoint,"Model":R.Binding.Model,"Input":Value,"Contract":R.Binding.Parameters["Contract"]}),
        ))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Value: &Value,
    ) -> Result<()> {
        let Context = Context.ok_or_else(|| InvalidInput("Tensor inputs need a Session"))?;
        self.Read(&Context.SessionId, &Wire::Input(Value)?).await?;
        Ok(())
    }
    fn NativeUsage(&self, _Usage: &Value) -> GatewayUsage {
        GatewayUsage {
            Quantities: vec![GatewayUsageQuantity {
                Metric: "Request".into(),
                Unit: "Request".into(),
                Quantity: Some("1".into()),
                Provenance: GatewayUsageProvenance::Reported,
                IncludedIn: None,
            }],
            ReportedTier: None,
            Raw: Some(BTreeMap::from([("InferenceRequests".into(), json!(1))])),
        }
    }
    fn QuotaBounds(&self, _R: &ResolvedCapability, _Value: &Value) -> Result<Vec<QuotaBound>> {
        Ok(vec![QuotaBound {
            Metric: "Request".into(),
            Unit: "Request".into(),
            Quantity: "1".into(),
            Currency: None,
        }])
    }
    fn CostBound(&self, _R: &ResolvedCapability, _Value: &Value) -> Result<Option<CostBound>> {
        Ok(Some(CostBound {
            Quantities: BTreeMap::from([(("Request".into(), "Request".into()), 1)]),
            ..Default::default()
        }))
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        R: &ResolvedCapability,
        CallId: &str,
        Value: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(R)?;
        let Model = ModelName(R.Binding.Model.as_deref().unwrap_or(""))?;
        let Contract = Wire::Contract(&R.Binding.Parameters["Contract"])?;
        let Input = Wire::Input(Value)?;
        Wire::Check(&Contract, &Input)?;
        let Parts = self.Read(&Context.SessionId, &Input).await?;
        let Header = Wire::Header(&Input, &Parts.iter().map(Vec::len).collect::<Vec<_>>())?;
        let Split = Header.len();
        let Length = Split + Parts.iter().map(Vec::len).sum::<usize>();
        let Stream = futures_util::stream::iter(
            std::iter::once(Header)
                .chain(Parts)
                .map(Ok::<_, std::io::Error>),
        );
        let Request = self
            .Transport
            .ClientFor(&R.Instance.Endpoint)
            .post(Endpoint(&R.Instance, &["models", Model, "infer"])?)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .header(reqwest::header::CONTENT_LENGTH, Length)
            .header(SplitHeader, Split)
            .body(reqwest::Body::wrap_stream(Stream));
        let Response = self.Send(&R.Instance, Request).await?;
        let Headers = Response.headers().get_all(SplitHeader);
        let Split = Headers
            .iter()
            .next()
            .filter(|_| Headers.iter().count() == 1)
            .and_then(|H| H.to_str().ok())
            .and_then(|S| S.parse::<usize>().ok())
            .filter(|&N| N > 0 && N <= HeaderLimit)
            .ok_or_else(|| Fault::New("Tensor.Header", "Missing or invalid Triton header split"))?;
        let Data = BoundedBody(Response, Split + BodyLimit).await?;
        let Rows = Wire::Parse(Model, &Contract, &Input.Outputs, Split, &Data)?;
        let mut Artifacts = Vec::new();
        let mut Outputs = Vec::new();
        for Row in Rows {
            let Reference=self.Artifacts.PublishMedia(&Context.SessionId,Row.Bytes,"application/octet-stream",json!({"Kind":"Tensor","Name":Row.Name,"Datatype":Row.Datatype,"Shape":Row.Shape,"CallId":CallId})).await?;
            Outputs.push(json!({"Name":Row.Name,"Datatype":Row.Datatype,"Shape":Row.Shape,"ArtifactId":Reference.Id}));
            Artifacts.push(Reference);
        }
        let Data = json!({"Outputs":Outputs});
        Ok(CapabilityOutput {
            Summary: Data.clone(),
            Data,
            Usage: json!({"InferenceRequests":1}),
            Artifacts,
        })
    }
}
