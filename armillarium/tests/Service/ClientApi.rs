use super::*;
use reqwest::Method;

impl Fixture {
    /// Publishes the Route `pool` over the fixture binding.
    pub(super) async fn PublishPool(&self) {
        use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;
        for (Kind, Value) in [
            (
                "Policies",
                json!({"Id":"p","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":1000,"MaxQueued":16}),
            ),
            // The enrolled fixture model already has its instance policy.
            (
                "Routes",
                json!({"Id":"pool","Revision":1,"Enabled":true,"Aliases":[],"Strategy":"Priority","Policy":{"Id":"p"},"Requirements":{"Capabilities":["Chat"],"Profiles":["Agent"],"ContinuationFormats":[]},"Candidates":[{"Id":"brain","Target":{"Kind":"Model","Reference":{"Id":"brain"}},"Priority":0,"Weight":1}]}),
            ),
        ] {
            self.Service
                .Store
                .PublishGatewayConfiguration(
                    &serde_json::from_value(json!({"OperationId":ArmillaryServerPorts::Id(),"ExpectedRevision":0,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap(),
                )
                .await
                .unwrap();
        }
    }
    pub(super) fn With(&self, Key: &str, Method: Method, Path: &str) -> reqwest::RequestBuilder {
        self.Client
            .request(Method, format!("{}{Path}", self.Url))
            .bearer_auth(Key)
            .header("Armillary-Protocol", "3.0")
    }
    pub(super) async fn Issue(&self, Principal: &str, Access: &Value) -> String {
        let Issued: Value = self
            .Request(
                Method::POST,
                &format!("/Api/V3/Principals/{Principal}/Keys"),
            )
            .json(&json!({"Name":"Client","Access":Access}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        ValidateDocument("KeyIssued", &Issued).unwrap();
        Issued["Secret"].as_str().unwrap().to_owned()
    }
}
pub(super) async fn Refusal(Response: reqwest::Response) -> (u16, String) {
    let Status = Response.status().as_u16();
    let Body: Value = Response.json().await.unwrap();
    (Status, Body["Error"]["Code"].as_str().unwrap().to_owned())
}

#[tokio::test]
async fn ScopedKeysCallGrantedModelsAndLoseAccessWhenRevoked() {
    let Fixture = Fixture::New(false).await;
    Fixture.PublishPool().await;
    let Access = json!({"Scopes":["Models:Read","Calls:Read","Calls:Write"],"Grants":{"Models":{"Kind":"Ids","Ids":["pool"]},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}});
    let Principal: Value = Fixture
        .Request(Method::POST, "/Api/V3/Principals")
        .json(&json!({"Id":"reader","Name":"Reader","Access":Access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("PrincipalView", &Principal).unwrap();
    let Key = Fixture.Issue("reader", &Access).await;

    let Identity: Value = Fixture
        .With(&Key, Method::GET, "/Api/V3/Auth")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("AuthIdentity", &Identity).unwrap();
    assert_eq!(Identity["Principal"]["Id"], "reader");
    let Models: Value = Fixture
        .With(&Key, Method::GET, "/Api/V3/Models")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("ModelList", &Models).unwrap();
    assert_eq!(Models["Items"][0]["Model"], "pool");
    // Operations outside the key's scopes are refused before they run.
    for (Method, Path) in [
        (Method::POST, "/Api/V3/Sessions"),
        (Method::GET, "/Api/V3/Principals"),
        (Method::GET, "/Api/V3/Recipes"),
    ] {
        let Response = Fixture
            .With(&Key, Method, Path)
            .json(&json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"a"}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            Refusal(Response).await,
            (403, "Auth.ScopeMissing".into()),
            "{Path}"
        );
    }

    // A streamed call replays its status events and ends after the terminal one.
    let Body = json!({"Messages":[{"Role":"User","Blocks":[{"Kind":"Text","Text":"no-tool"}]}],"MaxOutputTokens":64});
    let Stream = Fixture
        .With(&Key, Method::POST, "/Api/V3/Models/pool/Calls")
        .header("Idempotency-Key", "First")
        .header(header::ACCEPT, "text/event-stream")
        .json(&Body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    let Events: Vec<Value> = Stream
        .lines()
        .filter_map(|Line| Line.strip_prefix("data:"))
        .map(|Data| serde_json::from_str(Data.trim()).unwrap())
        .collect();
    for Event in &Events {
        ValidateDocument("ModelCallEvent", Event).unwrap();
    }
    assert_eq!(Events.first().unwrap()["Kind"], "Call.Accepted");
    let Last = Events.last().unwrap();
    assert_eq!(Last["Kind"], "Call.Completed", "{Stream}");
    let CallId = Last["Call"]["Id"].as_str().unwrap().to_owned();
    // The same key returns the recorded call without another inference.
    let Requests = Fixture.Model.Requests.lock().await.len();
    let Replay: Value = Fixture
        .With(&Key, Method::POST, "/Api/V3/Models/pool/Calls")
        .header("Idempotency-Key", "First")
        .json(&Body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Replay["Id"], CallId.as_str());
    assert_eq!(Fixture.Model.Requests.lock().await.len(), Requests);
    let Call: Value = Fixture
        .With(&Key, Method::GET, &format!("/Api/V3/Calls/{CallId}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("ModelCall", &Call).unwrap();
    assert_eq!(Call["Status"], "Completed");
    assert_eq!(Call["Output"]["Blocks"][0]["Text"], "Done");
    // The owner's calls are its own; another principal reads none of them.
    let Page: Value = Fixture
        .Request(Method::GET, "/Api/V3/Calls")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Page["Items"], json!([]));
    assert_eq!(
        Refusal(
            Fixture
                .Request(Method::GET, &format!("/Api/V3/Calls/{CallId}"))
                .send()
                .await
                .unwrap()
        )
        .await,
        (404, "Call.NotFound".into())
    );

    // A key cannot carry access its principal lacks.
    let Wider = json!({"Scopes":["Sessions:Read"],"Grants":Access["Grants"]});
    let Response = Fixture
        .Request(Method::POST, "/Api/V3/Principals/reader/Keys")
        .json(&json!({"Name":"wider","Access":Wider}))
        .send()
        .await
        .unwrap();
    assert_eq!(Response.status(), 403);

    // Revoking the key ends it at once.
    let KeyId = Identity["Credential"]["KeyId"].as_str().unwrap();
    Fixture
        .Request(
            Method::POST,
            &format!("/Api/V3/Principals/reader/Keys/{KeyId}/Revoke"),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Response = Fixture
        .With(&Key, Method::GET, "/Api/V3/Models")
        .send()
        .await
        .unwrap();
    assert_eq!(Refusal(Response).await, (401, "Auth.KeyRevoked".into()));
    // Disabling the principal ends its other keys.
    let Other = Fixture.Issue("reader", &Access).await;
    Fixture
        .Request(Method::POST, "/Api/V3/Principals/reader/Disable")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Response = Fixture
        .With(&Other, Method::GET, "/Api/V3/Models")
        .send()
        .await
        .unwrap();
    assert_eq!(Refusal(Response).await.1, "Auth.PrincipalDisabled");
    Fixture.Stop().await;
}

#[tokio::test]
async fn BrowserSessionsEndWithTheirKeyAndIssuedKeysOutliveThem() {
    let Fixture = Fixture::New(false).await;
    // The session opens with its own key so the fixture key outlives it.
    let SessionKey = OwnerKey(&Fixture.Service).await;
    let Login = Fixture
        .With(&SessionKey, Method::POST, "/Api/V3/Auth")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Cookie = Login
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let Login: Value = Login.json().await.unwrap();
    ValidateDocument("BrowserLogin", &Login).unwrap();
    assert_eq!(Login["Identity"]["Credential"]["Kind"], "Browser");
    let Csrf = Login["CsrfToken"].as_str().unwrap();
    let Browser = |Method: Method, Path: &str| {
        Fixture
            .Client
            .request(Method, format!("{}{Path}", Fixture.Url))
            .header("Cookie", &Cookie)
            .header("Armillary-Protocol", "3.0")
            .header("X-CSRF-Token", Csrf)
    };
    let Access = json!({"Scopes":["Models:Read"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}});
    let Response = Browser(Method::POST, "/Api/V3/Principals/owner/Keys")
        .json(&json!({"Name":"fromBrowser","Access":Access}))
        .send()
        .await
        .unwrap();
    let Issued: Value = Response.error_for_status().unwrap().json().await.unwrap();
    let Issued = Issued["Secret"].as_str().unwrap();
    // The session lists principals with the key's access.
    assert!(
        Browser(Method::GET, "/Api/V3/Principals")
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    // Revoking the key behind the session ends the session.
    let KeyId = Login["Identity"]["Credential"]["KeyId"].as_str().unwrap();
    Fixture
        .Request(
            Method::POST,
            &format!("/Api/V3/Principals/owner/Keys/{KeyId}/Revoke"),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Response = Browser(Method::GET, "/Api/V3/Auth").send().await.unwrap();
    assert_eq!(Refusal(Response).await, (401, "Auth.KeyRevoked".into()));
    // A key the session issued outlives it.
    let Response = Fixture
        .Client
        .get(format!("{}/Api/V3/Auth", Fixture.Url))
        .bearer_auth(Issued)
        .header("Armillary-Protocol", "3.0")
        .send()
        .await
        .unwrap();
    assert!(Response.status().is_success());
    Fixture.Stop().await;
}

/// Reads an event stream until `pattern` appears, or fails after `limit`.
pub(super) async fn ReadUntil(
    Response: reqwest::Response,
    Pattern: &str,
    Limit: Duration,
) -> String {
    use futures_util::StreamExt;
    let mut Stream = Response.bytes_stream();
    let mut Text = String::new();
    tokio::time::timeout(Limit, async {
        while let Some(Chunk) = Stream.next().await {
            Text.push_str(&String::from_utf8_lossy(&Chunk.unwrap()));
            if Text.contains(Pattern) {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{Pattern} did not arrive: {Text}"));
    Text
}

#[tokio::test]
async fn AnotherKeyOfThePrincipalReturnsItsCallAndAnotherPrincipalNeverSeesIt() {
    let Fixture = Fixture::New(false).await;
    Fixture.PublishPool().await;
    let Access = json!({"Scopes":["Models:Read","Calls:Read","Calls:Write"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}});
    for Id in ["alice", "bob"] {
        Fixture
            .Request(Method::POST, "/Api/V3/Principals")
            .json(&json!({"Id":Id,"Name":Id,"Access":Access}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let (First, Second, Bob) = (
        Fixture.Issue("alice", &Access).await,
        Fixture.Issue("alice", &Access).await,
        Fixture.Issue("bob", &Access).await,
    );
    let Body = json!({"Messages":[{"Role":"User","Blocks":[{"Kind":"Text","Text":"no-tool"}]}]});
    let Call = |Key: &str| {
        Fixture
            .With(Key, Method::POST, "/Api/V3/Models/pool/Calls")
            .header("Idempotency-Key", "rotation")
            .json(&Body)
    };
    let Accepted: Value = Call(&First).send().await.unwrap().json().await.unwrap();
    let Id = Accepted["Id"].as_str().unwrap().to_owned();
    // The first key is rotated out; the retry with its successor is the same call.
    let Revoke = format!(
        "/Api/V3/Principals/alice/Keys/{}/Revoke",
        First.split('_').nth(2).unwrap()
    );
    Fixture
        .Request(Method::POST, &Revoke)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Retried: Value = Call(&Second).send().await.unwrap().json().await.unwrap();
    assert_eq!(Retried["Id"], Id.as_str());
    // The same idempotency key under another principal is another call.
    let Other: Value = Call(&Bob).send().await.unwrap().json().await.unwrap();
    assert_ne!(Other["Id"], Id.as_str());
    for Path in [
        format!("/Api/V3/Calls/{Id}"),
        format!("/Api/V3/Calls/{Id}/Events"),
    ] {
        let Response = Fixture.With(&Bob, Method::GET, &Path).send().await.unwrap();
        assert_eq!(
            Refusal(Response).await,
            (404, "Call.NotFound".into()),
            "{Path}"
        );
    }
    let Cancel = Fixture
        .With(&Bob, Method::POST, &format!("/Api/V3/Calls/{Id}/Cancel"))
        .send()
        .await
        .unwrap();
    assert_eq!(Refusal(Cancel).await, (404, "Call.NotFound".into()));
    Fixture.Stop().await;
}

#[tokio::test]
async fn RevokingAKeyEndsTheCallAndSessionStreamsItOpened() {
    let Fixture = Fixture::New(false).await;
    Fixture.PublishPool().await;
    let Access = json!({"Scopes":["Models:Read","Calls:Read","Calls:Write","Sessions:Read","Sessions:Write","Recipes:Read"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"Ids","Ids":["a"]}}});
    Fixture
        .Request(Method::POST, "/Api/V3/Principals")
        .json(&json!({"Id":"streamer","Name":"Streamer","Access":Access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Key = Fixture.Issue("streamer", &Access).await;
    let KeyId = Key.split('_').nth(2).unwrap().to_owned();
    // The stream client has no overall deadline; each read is bounded below.
    let Streaming = reqwest::Client::builder().no_proxy().build().unwrap();
    let Open = |Path: String| {
        Streaming
            .get(format!("{}{Path}", Fixture.Url))
            .bearer_auth(&Key)
            .header("Armillary-Protocol", "3.0")
            .send()
    };
    let Call: Value = Fixture
        .With(&Key, Method::POST, "/Api/V3/Models/pool/Calls")
        .header("Idempotency-Key", "slow")
        .json(&json!({"Messages":[{"Role":"User","Blocks":[{"Kind":"Text","Text":"slow"}]}]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let Session: SessionView = Fixture
        .With(&Key, Method::POST, "/Api/V3/Sessions")
        .json(&json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"a"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let CallStream = Open(format!(
        "/Api/V3/Calls/{}/Events",
        Call["Id"].as_str().unwrap()
    ))
    .await
    .unwrap();
    let SessionStream = Open(format!("/Api/V3/Sessions/{}/Events", Session.Id))
        .await
        .unwrap();
    assert!(CallStream.status().is_success() && SessionStream.status().is_success());
    Fixture
        .Request(
            Method::POST,
            &format!("/Api/V3/Principals/streamer/Keys/{KeyId}/Revoke"),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    for Stream in [CallStream, SessionStream] {
        let Text = ReadUntil(Stream, "Auth.KeyRevoked", Duration::from_secs(5)).await;
        assert!(Text.contains("event: Protocol.Error"), "{Text}");
    }
    Fixture.Stop().await;
}

#[tokio::test]
async fn SessionsAreReachedThroughWorkspaceAndRecipeGrants() {
    let Fixture = Fixture::New(false).await;
    // Sessions are reached through workspace and Recipe grants: the guest
    // shares the owner's Session in workspace a and cannot reach the one in b.
    let Shared = Fixture.Session("a").await;
    let Theirs = Fixture.Session("b").await;
    let Run = Fixture.Send(&Theirs, "no-tool", "theirs").await;
    Fixture
        .Service
        .Store
        .PublishConfig(
            "Recipes",
            0,
            json!({"Id":"other","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":2,"MaxOutputTokens":1024,"TimeoutSeconds":30}}),
        )
        .await
        .unwrap();
    let Access = json!({"Scopes":["Sessions:Read","Sessions:Write","Recipes:Read"],"Grants":{"Models":{"Kind":"Ids","Ids":[]},"Recipes":{"Kind":"Ids","Ids":["Agent"]},"Workspaces":{"Kind":"Ids","Ids":["a"]}}});
    Fixture
        .Request(Method::POST, "/Api/V3/Principals")
        .json(&json!({"Id":"guest","Name":"Guest","Access":Access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Guest = Fixture.Issue("guest", &Access).await;
    let Get = |Path: String| Fixture.With(&Guest, Method::GET, &Path).send();
    let Sessions: Value = Get("/Api/V3/Sessions".into())
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Sessions[0]["Id"], Shared.Id.as_str());
    assert_eq!(Sessions.as_array().unwrap().len(), 1);
    assert!(
        Get(format!("/Api/V3/Sessions/{}", Shared.Id))
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let Recipes: Value = Get("/Api/V3/Recipes".into())
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        Recipes["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|Recipe| Recipe["Recipe"]["Id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["Agent"]
    );
    let mut Refused = Vec::new();
    for Path in [
        format!("/Api/V3/Sessions/{}", Theirs.Id),
        format!("/Api/V3/Sessions/{}/Events", Theirs.Id),
        format!("/Api/V3/Sessions/{}/Jobs", Theirs.Id),
        format!("/Api/V3/Sessions/{}/Crons", Theirs.Id),
        format!("/Api/V3/Runs/{}", Run.Id),
    ] {
        Refused.push((Path.clone(), Refusal(Get(Path).await.unwrap()).await));
    }
    let Create = |Recipe: &str, Workspace: &str| {
        Fixture
            .With(&Guest, Method::POST, "/Api/V3/Sessions")
            .json(&json!({"Recipe":{"Id":Recipe,"Revision":1},"WorkspaceId":Workspace}))
            .send()
    };
    Refused.push((
        "workspace b".into(),
        Refusal(Create("Agent", "b").await.unwrap()).await,
    ));
    Refused.push((
        "recipe other".into(),
        Refusal(Create("other", "a").await.unwrap()).await,
    ));
    for (What, (Status, Code)) in &Refused {
        assert_eq!(*Status, 404, "{What}: {Code}");
    }
    // Inside its grants the guest creates Sessions as usual.
    let Mine = Create("Agent", "a").await.unwrap();
    assert!(Mine.status().is_success());
    let Sessions: Value = Get("/Api/V3/Sessions".into())
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Sessions.as_array().unwrap().len(), 2);
    Fixture.Stop().await;
}

#[tokio::test]
async fn OpenAiSubsetUsesBearerGrantsStreamsToolsAndImportsImagesOnce() {
    use ArmillaryServerPorts::Gateway::Ledger::GatewayLedger;
    let Fixture = Fixture::New(false).await;
    Fixture.PublishPool().await;
    let Access = json!({"Scopes":["Models:Read","Calls:Read","Calls:Write"],"Grants":{"Models":{"Kind":"Ids","Ids":["pool"]},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}});
    Fixture
        .Request(Method::POST, "/Api/V3/Principals")
        .json(&json!({"Id":"sdk","Name":"SDK","Access":Access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Key = Fixture.Issue("sdk", &Access).await;
    let Url = format!("{}/v1", Fixture.Url);
    let Models: Value = Fixture
        .Client
        .get(format!("{Url}/models"))
        .bearer_auth(&Key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Models["data"].as_array().unwrap().len(), 1);
    assert_eq!(Models["data"][0]["id"], "pool");
    let Send = |Body: Value, Id: &str| {
        Fixture
            .Client
            .post(format!("{Url}/chat/completions"))
            .bearer_auth(&Key)
            .header("Idempotency-Key", Id)
            .json(&Body)
    };
    let Tool = json!({"type":"function","function":{"name":"Read","parameters":{"type":"object","properties":{"Path":{"type":"string"}}}}});
    let Stream=Send(json!({"model":"pool","messages":[{"role":"user","content":"inspect"}],"tools":[Tool],"stream":true,"stream_options":{"include_usage":true}}),"stream")
        .send().await.unwrap().text().await.unwrap();
    for Part in [
        "reasoning_content",
        "Checking",
        "tool_calls",
        "Read",
        "prompt_tokens",
        "armillary",
        "[DONE]",
    ] {
        assert!(Stream.contains(Part), "{Part} missing in {Stream}");
    }
    let Body = json!({"model":"pool","messages":[{"role":"user","content":[
        {"type":"text","text":"look"},{"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="}}]}],"tools":[Tool]});
    let mut Id = None;
    for _ in 0..2 {
        let Reply: Value = Send(Body.clone(), "image")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(Reply["object"], "chat.completion", "{Reply}");
        let Call = Reply["id"].as_str().unwrap().to_owned();
        assert_eq!(&Call, Id.get_or_insert(Call.clone()));
        let Saved = Fixture
            .Service
            .Store
            .AcceptedModelCall(&Call)
            .await
            .unwrap();
        assert_eq!(
            Saved.Request.Messages[0].Blocks[1]
                .Artifact
                .as_ref()
                .unwrap()
                .Owner
                .Id,
            Call
        );
    }
    let Sent = Fixture.Model.Requests.lock().await;
    assert_eq!(Sent.len(), 2);
    assert!(Sent[1].to_string().contains("data:image/png;base64,"));
    drop(Sent);
    // Missing image egress must fail before any provider dispatch.
    let Remote = json!({"model":"pool","messages":[{"role":"user","content":[
        {"type":"image_url","image_url":{"url":"https://example.org/image.png"}}]}]});
    let Refused: Value = Send(Remote, "remote")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        Refused["error"]["code"], "Call.InputUnsupported",
        "{Refused}"
    );
    assert_eq!(Fixture.Model.Requests.lock().await.len(), 2);
    let Page = Fixture
        .Service
        .Store
        .GatewayUsage(
            &serde_json::from_value(
                json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut Calls = std::collections::BTreeSet::new();
    for Row in &Page.Items {
        let GatewayCallOwner::Client(Owner) = &Row.Call.Owner else {
            panic!("Expected a client-owned attempt");
        };
        assert_eq!(Owner.PrincipalId, "sdk");
        Calls.insert(Owner.CallId.as_str());
    }
    assert_eq!(Calls.len(), 2);
    assert!(Calls.contains(Id.as_deref().unwrap()));
    Fixture.Stop().await;
}
