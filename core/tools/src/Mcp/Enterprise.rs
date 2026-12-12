//! Signs in to an MCP server with the operator's enterprise identity (MCP extension SEP-990):
//! the identity provider exchanges an ID token for an assertion meant for the server's
//! authorization server, and that server exchanges the assertion for an access token.
use super::Config::{EndpointUrl, Fault, Secret};
use super::Transport::LimitedBody;
use ArmillaryServerPorts::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, Url, header};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

const Exchange: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const Bearer: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";
const AssertionType: &str = "urn:ietf:params:oauth:token-type:id-jag";
const IdTokenType: &str = "urn:ietf:params:oauth:token-type:id_token";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnterpriseIdentity {
    /// The identity provider and the client registered with it.
    pub Provider: OauthClient,
    /// The secret that holds the operator's ID token.
    pub IdToken: String,
    /// The authorization server of the MCP server and the client registered with it.
    pub Authorization: OauthClient,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Scope: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OauthClient {
    pub Issuer: String,
    pub ClientId: String,
    /// The secret that holds the client's password, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ClientSecret: Option<String>,
}
fn Refused(Message: &'static str) -> ArmillaryServerPorts::Fault {
    Fault("Mcp.Identity", Message)
}
fn Loopback(Url: &Url) -> bool {
    Url.host_str().is_some_and(|Host| {
        Host.trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|Address| Address.is_loopback())
    })
}
/// An address a credential may be sent to: HTTPS, or this machine.
fn Safe(Address: &str) -> Result<Url> {
    let Url = EndpointUrl(Address)?;
    if Url.scheme() == "https" || Loopback(&Url) {
        Ok(Url)
    } else {
        Err(Fault("Mcp.Config", "Enterprise sign-in requires HTTPS"))
    }
}
impl EnterpriseIdentity {
    pub(super) fn Validate(&self) -> Result<()> {
        for Client in [&self.Provider, &self.Authorization] {
            Safe(&Client.Issuer)?;
            if Client.ClientId.is_empty() || Client.ClientId.len() > 512 {
                return Err(Fault("Mcp.Config", "Invalid OAuth client ID"));
            }
        }
        Ok(())
    }
    /// The secrets it names.
    pub(super) fn Secrets(&self) -> impl Iterator<Item = &String> {
        std::iter::once(&self.IdToken)
            .chain(&self.Provider.ClientSecret)
            .chain(&self.Authorization.ClientSecret)
    }
    /// An access token for the MCP server at `resource`.
    pub(super) async fn AccessToken(
        &self,
        Resource: &Url,
        Secrets: &BTreeMap<String, PathBuf>,
    ) -> Result<String> {
        let mut Client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30));
        if Loopback(&Safe(&self.Provider.Issuer)?) {
            Client = Client.no_proxy();
        }
        let Client = Client
            .build()
            .map_err(|_| Refused("The sign-in client could not start"))?;
        let Provider = TokenEndpoint(&Client, &self.Provider.Issuer).await?;
        let Authorization = TokenEndpoint(&Client, &self.Authorization.Issuer).await?;

        let IdToken = Secret(&self.IdToken, Secrets).await?;
        let mut Form = vec![
            ("grant_type", Exchange),
            ("requested_token_type", AssertionType),
            ("audience", &self.Authorization.Issuer),
            ("resource", Resource.as_str()),
            ("subject_token", &IdToken),
            ("subject_token_type", IdTokenType),
        ];
        if let Some(Scope) = &self.Scope {
            Form.push(("scope", Scope));
        }
        let Exchanged = Grant(&Client, Provider, &self.Provider, &Form, Secrets).await?;
        if Exchanged["issued_token_type"] != AssertionType {
            return Err(Refused(
                "The identity provider issued another kind of token",
            ));
        }
        let Assertion = Token(&Exchanged)?;

        let mut Form = vec![("grant_type", Bearer), ("assertion", Assertion)];
        if let Some(Scope) = &self.Scope {
            Form.push(("scope", Scope));
        }
        let Granted = Grant(&Client, Authorization, &self.Authorization, &Form, Secrets).await?;
        Token(&Granted).map(str::to_owned)
    }
}
fn Token(Value: &Value) -> Result<&str> {
    Value["access_token"]
        .as_str()
        .filter(|Token| !Token.is_empty())
        .ok_or_else(|| Refused("A sign-in server answered without a token"))
}
async fn Fetched(Request: reqwest::RequestBuilder) -> Result<Option<Value>> {
    let Response = Request
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|_| Refused("A sign-in server cannot be reached"))?;
    if Response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !Response.status().is_success() {
        return Err(Refused(if Response.status().is_client_error() {
            "A sign-in server refused the request; the ID token may have expired"
        } else {
            "A sign-in server failed"
        }));
    }
    serde_json::from_slice(&LimitedBody(Response).await?)
        .map(Some)
        .map_err(|_| Refused("A sign-in server answered without JSON"))
}
/// The token endpoint in the metadata of an issuer.
async fn TokenEndpoint(Client: &Client, Issuer: &str) -> Result<Url> {
    let Base = Safe(Issuer)?;
    let Path = Base.path().trim_end_matches('/');
    for Known in [
        format!("/.well-known/oauth-authorization-server{Path}"),
        format!("{Path}/.well-known/openid-configuration"),
    ] {
        let mut Url = Base.clone();
        Url.set_path(&Known);
        let Some(Metadata) = Fetched(Client.get(Url)).await? else {
            continue;
        };
        // Metadata of another issuer must not receive this one's tokens.
        if Metadata["issuer"]
            .as_str()
            .map(|Found| Found.trim_end_matches('/'))
            != Some(Issuer.trim_end_matches('/'))
        {
            return Err(Refused("Sign-in metadata names another issuer"));
        }
        let Endpoint = Metadata["token_endpoint"]
            .as_str()
            .ok_or_else(|| Refused("Sign-in metadata names no token endpoint"))?;
        return Safe(Endpoint);
    }
    Err(Refused("The issuer publishes no sign-in metadata"))
}
async fn Grant(
    Client: &Client,
    Endpoint: Url,
    Account: &OauthClient,
    Form: &[(&str, &str)],
    Secrets: &BTreeMap<String, PathBuf>,
) -> Result<Value> {
    let mut Request = Client
        .post(Endpoint)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
    let mut Encoded = Url::parse("http://form").expect("A fixed URL");
    Encoded.query_pairs_mut().extend_pairs(Form);
    match &Account.ClientSecret {
        Some(Key) => {
            let Password = Secret(Key, Secrets).await?;
            let Encode = |Text: &str| {
                let mut Url = Url::parse("http://form").expect("A fixed URL");
                Url.query_pairs_mut().append_key_only(Text);
                Url.query().expect("One key").to_owned()
            };
            let Pair = format!("{}:{}", Encode(&Account.ClientId), Encode(&Password));
            let mut Value =
                header::HeaderValue::from_str(&format!("Basic {}", STANDARD.encode(Pair)))
                    .expect("Base64 is a header value");
            Value.set_sensitive(true);
            Request = Request.header(header::AUTHORIZATION, Value);
        }
        None => {
            Encoded
                .query_pairs_mut()
                .append_pair("client_id", &Account.ClientId);
        }
    }
    let Body = Encoded.query().expect("A form has fields").to_owned();
    Fetched(Request.body(Body))
        .await?
        .ok_or_else(|| Refused("The token endpoint does not exist"))
}
