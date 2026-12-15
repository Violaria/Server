use super::*;
use crate::Transport::{RequestFailure, ResponseFailure};
use reqwest::{RequestBuilder, Response, Url};
use std::time::Duration;

pub(super) fn Endpoint(I: &BackendInstance, Parts: &[&str]) -> Result<Url> {
    let Invalid = || {
        Fault::New(
            "Instance.Endpoint",
            "Use an Armillary Host URL or its /Api/V3 base",
        )
    };
    let mut Url = Url::parse(&I.Endpoint).map_err(|_| Invalid())?;
    if !matches!(Url.path().trim_end_matches('/'), "" | "/Api/V3") {
        return Err(Invalid());
    }
    let mut Path = Url.path_segments_mut().map_err(|_| Invalid())?;
    Path.clear().push("Api").push("V3");
    for Part in Parts {
        if matches!(*Part, "" | "." | "..") {
            return Err(Invalid());
        }
        Path.push(Part);
    }
    drop(Path);
    Ok(Url)
}
pub(super) async fn Send(Request: RequestBuilder, Limit: Duration) -> Result<Response> {
    let R = tokio::time::timeout(Limit, Request.send())
        .await
        .map_err(|_| Error("Remote Host timed out"))?
        .map_err(|E| RequestFailure(E, "Model.RemoteHost", "Armillary Host unavailable"))?;
    if R.status().is_success() {
        return Ok(R);
    }
    let mut F = ResponseFailure(
        &R,
        &[400, 401, 403, 404, 422, 429],
        "Model.RemoteHost",
        "Armillary refused the request",
    );
    if let Ok(Body) = Read(R, Limit).await {
        if let Some(Code) = Body["Error"]["Code"].as_str().filter(|Code| {
            matches!(
                *Code,
                "Gateway.LoopDetected" | "Gateway.HopExceeded" | "Call.ContractChanged"
            )
        }) {
            F.Code = Code.to_owned();
        }
    }
    Err(F)
}
pub(super) async fn Read(mut R: Response, Limit: Duration) -> Result<Value> {
    let mut Buffer = Vec::new();
    while let Some(Chunk) = tokio::time::timeout(Limit, R.chunk())
        .await
        .map_err(|_| Error("Remote Host idle"))?
        .map_err(|_| Error("Incomplete Host response"))?
    {
        if Chunk.len() > MaxBytes.saturating_sub(Buffer.len()) {
            return Err(Error("Oversize Host response"));
        }
        Buffer.extend_from_slice(&Chunk);
    }
    serde_json::from_slice(&Buffer).map_err(|_| Error("Invalid Host response"))
}
pub(super) fn Decode<T: serde::de::DeserializeOwned>(Name: &str, Value: Value) -> Result<T> {
    ArmillaryProtocol::ValidateDocument(Name, &Value)
        .map_err(|_| Error("Remote document violates Protocol"))?;
    serde_json::from_value(Value).map_err(|_| Error("Invalid remote document"))
}
impl ArmillaryDriver {
    pub(super) async fn Request(
        &self,
        I: &BackendInstance,
        Via: &[String],
        Path: &[&str],
        Write: bool,
    ) -> Result<RequestBuilder> {
        let Token = self
            .Transport
            .Secret(I)
            .await?
            .ok_or_else(|| Fault::New("Instance.Credential", "Model API key required"))?;
        let mut Chain = Via.to_vec();
        Chain.push(self.HostId.clone());
        let Url = Endpoint(I, Path)?;
        let Client = self.Transport.ClientFor(&I.Endpoint);
        Ok(if Write {
            Client.post(Url)
        } else {
            Client.get(Url)
        }
        .bearer_auth(Token)
        .header(
            ArmillaryProtocol::ProtocolHeader,
            ArmillaryProtocol::CurrentProtocolVersion,
        )
        .header("Armillary-Via", Chain.join(",")))
    }
    pub(super) async fn Discover(&self, I: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(I)?;
        let Limit = Duration::from_secs(30);
        let mut Models = Vec::new();
        let mut Details = serde_json::Map::new();
        let mut Seen = std::collections::BTreeSet::new();
        let mut After = None::<String>;
        loop {
            let mut Request = self.Request(I, &[], &["Models"], false).await?;
            if let Some(Id) = After {
                Request = Request.query(&[("After", Id)])
            }
            let Page: ModelList =
                Decode("ModelList", Read(Send(Request, Limit).await?, Limit).await?)?;
            for Item in Page.Items.into_iter().filter(|M| M.Enabled) {
                if Details.contains_key(&Item.Model) || Models.len() >= 256 {
                    return Err(Error("Invalid or oversized model directory"));
                }
                let Get = self
                    .Request(I, &[], &["Models", &Item.Model], false)
                    .await?;
                let M: ModelContract =
                    Decode("ModelContract", Read(Send(Get, Limit).await?, Limit).await?)?;
                if !M.Enabled || M.Model != Item.Model || M.Revision != Item.Revision {
                    return Err(Error("Remote model changed during discovery"));
                }
                Details.insert(M.Model.clone(),json!({"Capabilities":M.Capabilities,"ContextTokens":M.ContextTokens,"MaxOutputTokens":M.MaxOutputTokens,"Contract":M}));
                Models.push(M.Model);
            }
            let Some(Next) = Page.Next else { break };
            if !Seen.insert(Next.clone()) || Seen.len() > 256 {
                return Err(Error("Invalid model cursor"));
            }
            After = Some(Next)
        }
        Ok(json!({"Models":Models,"ModelDetails":Details}))
    }
}
