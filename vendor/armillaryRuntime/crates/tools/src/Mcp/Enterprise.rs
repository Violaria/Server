//! Signs in to an MCP server with the operator's enterprise identity (MCP extension SEP-990):
//! the identity provider exchanges an ID token for an assertion meant for the server's
//! authorization server, and that server exchanges the assertion for an access token.
use super::Config::{endpointUrl, fault, secret};
use super::Transport::limitedBody;
use ArmillaryCore::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, Url, header};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

const EXCHANGE: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const BEARER: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";
const ASSERTION: &str = "urn:ietf:params:oauth:token-type:id-jag";
const ID_TOKEN: &str = "urn:ietf:params:oauth:token-type:id_token";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnterpriseIdentity {
    /// The identity provider and the client registered with it.
    pub provider: OauthClient,
    /// The secret that holds the operator's ID token.
    pub idToken: String,
    /// The authorization server of the MCP server and the client registered with it.
    pub authorization: OauthClient,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OauthClient {
    pub issuer: String,
    pub clientId: String,
    /// The secret that holds the client's password, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clientSecret: Option<String>,
}
fn refused(message: &'static str) -> ArmillaryCore::Fault {
    fault("mcp.identity", message)
}
fn loopback(url: &Url) -> bool {
    url.host_str().is_some_and(|host| {
        host.trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
    })
}
/// An address a credential may be sent to: HTTPS, or this machine.
fn safe(address: &str) -> Result<Url> {
    let url = endpointUrl(address)?;
    if url.scheme() == "https" || loopback(&url) {
        Ok(url)
    } else {
        Err(fault("mcp.config", "Enterprise sign-in requires HTTPS"))
    }
}
impl EnterpriseIdentity {
    pub(super) fn validate(&self) -> Result<()> {
        for client in [&self.provider, &self.authorization] {
            safe(&client.issuer)?;
            if client.clientId.is_empty() || client.clientId.len() > 512 {
                return Err(fault("mcp.config", "Invalid OAuth client ID"));
            }
        }
        Ok(())
    }
    /// The secrets it names.
    pub(super) fn secrets(&self) -> impl Iterator<Item = &String> {
        std::iter::once(&self.idToken)
            .chain(&self.provider.clientSecret)
            .chain(&self.authorization.clientSecret)
    }
    /// An access token for the MCP server at `resource`.
    pub(super) async fn accessToken(
        &self,
        resource: &Url,
        secrets: &BTreeMap<String, PathBuf>,
    ) -> Result<String> {
        let mut client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30));
        if loopback(&safe(&self.provider.issuer)?) {
            client = client.no_proxy();
        }
        let client = client
            .build()
            .map_err(|_| refused("The sign-in client could not start"))?;
        let provider = tokenEndpoint(&client, &self.provider.issuer).await?;
        let authorization = tokenEndpoint(&client, &self.authorization.issuer).await?;

        let idToken = secret(&self.idToken, secrets).await?;
        let mut form = vec![
            ("grant_type", EXCHANGE),
            ("requested_token_type", ASSERTION),
            ("audience", &self.authorization.issuer),
            ("resource", resource.as_str()),
            ("subject_token", &idToken),
            ("subject_token_type", ID_TOKEN),
        ];
        if let Some(scope) = &self.scope {
            form.push(("scope", scope));
        }
        let exchanged = grant(&client, provider, &self.provider, &form, secrets).await?;
        if exchanged["issued_token_type"] != ASSERTION {
            return Err(refused(
                "The identity provider issued another kind of token",
            ));
        }
        let assertion = token(&exchanged)?;

        let mut form = vec![("grant_type", BEARER), ("assertion", assertion)];
        if let Some(scope) = &self.scope {
            form.push(("scope", scope));
        }
        let granted = grant(&client, authorization, &self.authorization, &form, secrets).await?;
        token(&granted).map(str::to_owned)
    }
}
fn token(value: &Value) -> Result<&str> {
    value["access_token"]
        .as_str()
        .filter(|token| !token.is_empty())
        .ok_or_else(|| refused("A sign-in server answered without a token"))
}
async fn fetched(request: reqwest::RequestBuilder) -> Result<Option<Value>> {
    let response = request
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|_| refused("A sign-in server cannot be reached"))?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !response.status().is_success() {
        return Err(refused(if response.status().is_client_error() {
            "A sign-in server refused the request; the ID token may have expired"
        } else {
            "A sign-in server failed"
        }));
    }
    serde_json::from_slice(&limitedBody(response).await?)
        .map(Some)
        .map_err(|_| refused("A sign-in server answered without JSON"))
}
/// The token endpoint in the metadata of an issuer.
async fn tokenEndpoint(client: &Client, issuer: &str) -> Result<Url> {
    let base = safe(issuer)?;
    let path = base.path().trim_end_matches('/');
    for known in [
        format!("/.well-known/oauth-authorization-server{path}"),
        format!("{path}/.well-known/openid-configuration"),
    ] {
        let mut url = base.clone();
        url.set_path(&known);
        let Some(metadata) = fetched(client.get(url)).await? else {
            continue;
        };
        // Metadata of another issuer must not receive this one's tokens.
        if metadata["issuer"]
            .as_str()
            .map(|found| found.trim_end_matches('/'))
            != Some(issuer.trim_end_matches('/'))
        {
            return Err(refused("Sign-in metadata names another issuer"));
        }
        let endpoint = metadata["token_endpoint"]
            .as_str()
            .ok_or_else(|| refused("Sign-in metadata names no token endpoint"))?;
        return safe(endpoint);
    }
    Err(refused("The issuer publishes no sign-in metadata"))
}
async fn grant(
    client: &Client,
    endpoint: Url,
    account: &OauthClient,
    form: &[(&str, &str)],
    secrets: &BTreeMap<String, PathBuf>,
) -> Result<Value> {
    let mut request = client
        .post(endpoint)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
    let mut encoded = Url::parse("http://form").expect("A fixed URL");
    encoded.query_pairs_mut().extend_pairs(form);
    match &account.clientSecret {
        Some(key) => {
            let password = secret(key, secrets).await?;
            let encode = |text: &str| {
                let mut url = Url::parse("http://form").expect("A fixed URL");
                url.query_pairs_mut().append_key_only(text);
                url.query().expect("One key").to_owned()
            };
            let pair = format!("{}:{}", encode(&account.clientId), encode(&password));
            let mut value =
                header::HeaderValue::from_str(&format!("Basic {}", STANDARD.encode(pair)))
                    .expect("Base64 is a header value");
            value.set_sensitive(true);
            request = request.header(header::AUTHORIZATION, value);
        }
        None => {
            encoded
                .query_pairs_mut()
                .append_pair("client_id", &account.clientId);
        }
    }
    let body = encoded.query().expect("A form has fields").to_owned();
    fetched(request.body(body))
        .await?
        .ok_or_else(|| refused("The token endpoint does not exist"))
}
