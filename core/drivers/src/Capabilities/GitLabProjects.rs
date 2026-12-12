//! GitLab. Its search finds code only by words and within one project, so the
//! Host keeps a copy of the projects knowledge bases select and searches that;
//! this lists the projects, groups and snippets an access token sees.
use super::MarkdownSources::NoteSource;
use super::*;
use std::time::Duration;

pub struct GitLab {
    pub Transport: Arc<HttpTransport>,
}
const AnswerLimit: Duration = Duration::from_secs(60);
const AnswerBytes: usize = 16_777_216;
/// Entries of one answer, and answers of one listing.
const PerPage: usize = 100;
const Listings: usize = 50;

/// A project the token sees.
#[derive(Clone, Debug, PartialEq)]
pub struct GitLabProject {
    pub Id: u64,
    /// The path with its namespace, as its address writes it.
    pub Path: String,
    pub Name: String,
    /// None for a project without commits.
    pub Branch: Option<String>,
    pub Wiki: bool,
    pub Snippets: bool,
}
/// A snippet of a project.
#[derive(Clone, Debug, PartialEq)]
pub struct GitLabSnippet {
    pub Id: u64,
    pub Title: String,
}

/// A path with its namespace, as one segment of an API address.
fn Encoded(Path: &str) -> String {
    url::form_urlencoded::byte_serialize(Path.as_bytes()).collect()
}
fn Project(Value: &Value) -> Option<GitLabProject> {
    if Value["archived"] == true {
        return None;
    }
    let Enabled = |Level: &str, Flag: &str| match Value[Level].as_str() {
        Some(Level) => Level != "disabled",
        None => Value[Flag] == true,
    };
    let Path = Value["path_with_namespace"].as_str()?;
    // A path is names of letters, digits, `_`, `-` and `.`, none of them hidden.
    let Valid = Path.split('/').all(|Name| {
        !Name.is_empty()
            && !Name.starts_with(['.', '-'])
            && Name
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || b"_-.".contains(&Byte))
    });
    Valid.then(|| GitLabProject {
        Id: Value["id"].as_u64().unwrap_or_default(),
        Path: Path.to_owned(),
        Name: Value["name_with_namespace"]
            .as_str()
            .unwrap_or(Path)
            .to_owned(),
        Branch: Value["default_branch"]
            .as_str()
            .filter(|_| Value["empty_repo"] != true)
            .map(str::to_owned),
        Wiki: Enabled("wiki_access_level", "wiki_enabled"),
        Snippets: Enabled("snippets_access_level", "snippets_enabled"),
    })
}

impl GitLab {
    fn Api(Instance: &BackendInstance) -> String {
        format!("{}/api/v4", Instance.Endpoint.trim_end_matches('/'))
    }
    /// The address git reads a repository of the service at: a project, its
    /// wiki (`.wiki`) or a snippet (`/snippets/<ID>`), by its path.
    pub fn Remote(Instance: &BackendInstance, Path: &str) -> String {
        format!("{}/{Path}.git", Instance.Endpoint.trim_end_matches('/'))
    }
    /// The token the instance was given.
    pub async fn Token(&self, Instance: &BackendInstance) -> Result<String> {
        self.Transport
            .Secret(Instance)
            .await?
            .filter(|Token| !Token.trim().is_empty())
            .ok_or_else(|| Fault::New("Secret.Missing", "GitLab needs an access token"))
    }
    /// One read. None tells that the token does not see what it asks for;
    /// the second value is the next page of a listing.
    async fn Get(
        &self,
        Instance: &BackendInstance,
        Path: &str,
    ) -> Result<Option<(Value, Option<String>)>> {
        let Endpoint = format!("{}/{Path}", Self::Api(Instance));
        let Token = self.Token(Instance).await?;
        let Response = self
            .Transport
            .ClientFor(&Endpoint)
            .get(&Endpoint)
            .header("PRIVATE-TOKEN", Token)
            .timeout(AnswerLimit)
            .send()
            .await
            .map_err(|Error| {
                crate::Transport::RequestFailure(
                    Error,
                    "Capability.Unavailable",
                    "GitLab could not be reached",
                )
            })?;
        let Status = Response.status();
        // A project or group that was renamed or moved answers its old path
        // with a redirect: the path names nothing any more.
        if Status.as_u16() == 404 || Status.is_redirection() {
            return Ok(None);
        }
        if !Status.is_success() {
            return Err(crate::Transport::ResponseFailure(
                &Response,
                &[401, 403, 429],
                "Capability.Http",
                "GitLab refused the request",
            ));
        }
        let Next = Response
            .headers()
            .get("x-next-page")
            .and_then(|Value| Value.to_str().ok())
            .filter(|Page| !Page.is_empty())
            .map(str::to_owned);
        let Bytes = BoundedBody(Response, AnswerBytes).await?;
        let Body = serde_json::from_slice(&Bytes)
            .map_err(|_| InvalidOutput("GitLab returned invalid JSON"))?;
        Ok(Some((Body, Next)))
    }
    /// Every entry of a listing.
    async fn Listing(&self, Instance: &BackendInstance, Path: &str) -> Result<Vec<Value>> {
        let Joiner = if Path.contains('?') { '&' } else { '?' };
        let mut Entries = vec![];
        let mut Page = "1".to_owned();
        for _ in 0..Listings {
            let Some((Body, Next)) = self
                .Get(
                    Instance,
                    &format!("{Path}{Joiner}per_page={PerPage}&page={Page}"),
                )
                .await?
            else {
                break;
            };
            Entries.extend(
                Body.as_array()
                    .ok_or_else(|| InvalidOutput("GitLab returned no list"))?
                    .iter()
                    .cloned(),
            );
            match Next {
                Some(Next) => Page = Next,
                None => break,
            }
        }
        Ok(Entries)
    }
    /// The projects the token is a member of.
    pub async fn Projects(&self, Instance: &BackendInstance) -> Result<Vec<GitLabProject>> {
        let Found = self
            .Listing(
                Instance,
                "projects?membership=true&archived=false&order_by=path&sort=asc",
            )
            .await?;
        Ok(Found.iter().filter_map(Project).collect())
    }
    /// The full paths of the groups the token sees.
    pub async fn Groups(&self, Instance: &BackendInstance) -> Result<Vec<String>> {
        let Found = self
            .Listing(Instance, "groups?order_by=path&sort=asc")
            .await?;
        Ok(Found
            .iter()
            .filter_map(|Group| Group["full_path"].as_str().map(str::to_owned))
            .collect())
    }
    /// The projects of a group and of its subgroups; none for a group the
    /// token does not see.
    pub async fn GroupProjects(
        &self,
        Instance: &BackendInstance,
        Group: &str,
    ) -> Result<Vec<GitLabProject>> {
        let Found = self
            .Listing(
                Instance,
                &format!(
                    "groups/{}/projects?include_subgroups=true&archived=false",
                    Encoded(Group)
                ),
            )
            .await?;
        Ok(Found.iter().filter_map(Project).collect())
    }
    /// A project by its path; none when the token does not see it.
    pub async fn Project(
        &self,
        Instance: &BackendInstance,
        Path: &str,
    ) -> Result<Option<GitLabProject>> {
        let Found = self
            .Get(Instance, &format!("projects/{}", Encoded(Path)))
            .await?;
        Ok(Found.and_then(|(Body, _)| Project(&Body)))
    }
    /// The snippets of a project.
    pub async fn Snippets(
        &self,
        Instance: &BackendInstance,
        Project: u64,
    ) -> Result<Vec<GitLabSnippet>> {
        let Found = self
            .Listing(Instance, &format!("projects/{Project}/snippets"))
            .await?;
        Ok(Found
            .iter()
            .filter_map(|Snippet| {
                Some(GitLabSnippet {
                    Id: Snippet["id"].as_u64()?,
                    Title: Snippet["title"].as_str().unwrap_or_default().to_owned(),
                })
            })
            .collect())
    }
}
#[async_trait::async_trait]
impl NoteSource for GitLab {
    const Id: &'static str = "GitLab";
    const Family: &'static str = "GitLab";
    const Repositories: bool = true;
    fn Instance(&self, Instance: &BackendInstance) -> Result<()> {
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Reach(&self, Instance: &BackendInstance) -> Result<()> {
        let Answer = tokio::time::timeout(crate::Transport::ProbeLimit, self.Get(Instance, "user"))
            .await
            .map_err(|_| Fault::New("Capability.Unavailable", "GitLab did not answer in time"))??;
        Answer
            .map(|_| ())
            .ok_or_else(|| Fault::New("Capability.Http", "GitLab has no API at this address"))
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn AProjectIsReadWithWhatItHasAndHiddenPathsArePassedOver() {
        let Found = Project(&json!({
            "id":7,"path_with_namespace":"Armillary/Runtime","name_with_namespace":"Armillary / Runtime",
            "default_branch":"main","empty_repo":false,"archived":false,
            "wiki_access_level":"enabled","snippets_access_level":"disabled"
        }))
        .unwrap();
        assert_eq!(Found.Path, "Armillary/Runtime");
        assert_eq!(Found.Branch.as_deref(), Some("main"));
        assert!(Found.Wiki && !Found.Snippets);
        assert!(Project(&json!({"id":1,"path_with_namespace":"a/.b"})).is_none());
        assert!(Project(&json!({"id":1,"path_with_namespace":"a/b","archived":true})).is_none());
        let Empty = Project(
            &json!({"id":2,"path_with_namespace":"a/b","default_branch":"main","empty_repo":true}),
        )
        .unwrap();
        assert_eq!(Empty.Branch, None);
        assert_eq!(Encoded("Armillary/Runtime"), "Armillary%2FRuntime");
    }
}
