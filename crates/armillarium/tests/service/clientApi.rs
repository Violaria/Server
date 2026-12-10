use super::*;
use reqwest::Method;

impl Fixture {
    /// Publishes the Route `pool` over the fixture binding.
    async fn publishPool(&self) {
        use armillaryCore::gateway::GatewayConfigurationStore;
        for (kind, value) in [
            (
                "policies",
                json!({"id":"p","revision":1,"maximumLocality":"local","retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":1000,"maxQueued":16}),
            ),
            (
                "instancePolicies",
                json!({"id":"local","revision":1,"instance":{"id":"local","revision":1},"enabled":true,"locality":"local"}),
            ),
            (
                "routes",
                json!({"id":"pool","revision":1,"enabled":true,"aliases":[],"strategy":"priority","policy":{"id":"p","revision":1},"requirements":{"capabilities":["chat"],"profiles":["agent"],"continuationFormats":[]},"candidates":[{"id":"brain","target":{"kind":"model","reference":{"id":"brain","revision":1}},"priority":0,"weight":1}]}),
            ),
        ] {
            self.service
                .store
                .publishGatewayConfiguration(
                    &serde_json::from_value(json!({"operationId":armillaryCore::id(),"expectedRevision":0,"configuration":{"kind":kind,"value":value}})).unwrap(),
                )
                .await
                .unwrap();
        }
    }
    pub(super) fn with(&self, key: &str, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.url))
            .bearer_auth(key)
            .header("Armillary-Protocol", "2.0")
    }
    pub(super) async fn issue(&self, principal: &str, access: &Value) -> String {
        let issued: Value = self
            .request(
                Method::POST,
                &format!("/api/v2/principals/{principal}/keys"),
            )
            .json(&json!({"name":"client","access":access}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        validate("KeyIssued", &issued).unwrap();
        issued["secret"].as_str().unwrap().to_owned()
    }
}
pub(super) async fn refusal(response: reqwest::Response) -> (u16, String) {
    let status = response.status().as_u16();
    let body: Value = response.json().await.unwrap();
    (status, body["error"]["code"].as_str().unwrap().to_owned())
}

#[tokio::test]
async fn scopedKeysCallGrantedModelsAndLoseAccessWhenRevoked() {
    let fixture = Fixture::new(false).await;
    fixture.publishPool().await;
    let access = json!({"scopes":["models:read","calls:read","calls:write"],"grants":{"models":{"kind":"ids","ids":["pool"]},"recipes":{"kind":"ids","ids":[]},"workspaces":{"kind":"ids","ids":[]}}});
    let principal: Value = fixture
        .request(Method::POST, "/api/v2/principals")
        .json(&json!({"id":"reader","name":"Reader","access":access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    validate("PrincipalView", &principal).unwrap();
    let key = fixture.issue("reader", &access).await;

    let identity: Value = fixture
        .with(&key, Method::GET, "/api/v2/auth")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    validate("AuthIdentity", &identity).unwrap();
    assert_eq!(identity["principal"]["id"], "reader");
    let models: Value = fixture
        .with(&key, Method::GET, "/api/v2/models")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    validate("ModelList", &models).unwrap();
    assert_eq!(models["items"][0]["model"], "pool");
    // Operations outside the key's scopes are refused before they run.
    for (method, path) in [
        (Method::POST, "/api/v2/sessions"),
        (Method::GET, "/api/v2/principals"),
        (Method::GET, "/api/v2/recipes"),
    ] {
        let response = fixture
            .with(&key, method, path)
            .json(&json!({"recipe":{"id":"agent","revision":1},"workspaceId":"a"}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            refusal(response).await,
            (403, "auth.scopeMissing".into()),
            "{path}"
        );
    }

    // A streamed call replays its status events and ends after the terminal one.
    let body = json!({"messages":[{"role":"user","blocks":[{"kind":"text","text":"no-tool"}]}],"maxOutputTokens":64});
    let stream = fixture
        .with(&key, Method::POST, "/api/v2/models/pool/calls")
        .header("Idempotency-Key", "first")
        .header(header::ACCEPT, "text/event-stream")
        .json(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    let events: Vec<Value> = stream
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|data| serde_json::from_str(data.trim()).unwrap())
        .collect();
    for event in &events {
        validate("ModelCallEvent", event).unwrap();
    }
    assert_eq!(events.first().unwrap()["kind"], "call.accepted");
    let last = events.last().unwrap();
    assert_eq!(last["kind"], "call.completed", "{stream}");
    let callId = last["call"]["id"].as_str().unwrap().to_owned();
    // The same key returns the recorded call without another inference.
    let requests = fixture.model.requests.lock().await.len();
    let replay: Value = fixture
        .with(&key, Method::POST, "/api/v2/models/pool/calls")
        .header("Idempotency-Key", "first")
        .json(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay["id"], callId.as_str());
    assert_eq!(fixture.model.requests.lock().await.len(), requests);
    let call: Value = fixture
        .with(&key, Method::GET, &format!("/api/v2/calls/{callId}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    validate("ModelCall", &call).unwrap();
    assert_eq!(call["status"], "completed");
    assert_eq!(call["output"]["blocks"][0]["text"], "done");
    // The owner's calls are its own; another principal reads none of them.
    let page: Value = fixture
        .request(Method::GET, "/api/v2/calls")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page["items"], json!([]));
    assert_eq!(
        refusal(
            fixture
                .request(Method::GET, &format!("/api/v2/calls/{callId}"))
                .send()
                .await
                .unwrap()
        )
        .await,
        (404, "call.notFound".into())
    );

    // A key cannot carry access its principal lacks.
    let wider = json!({"scopes":["sessions:read"],"grants":access["grants"]});
    let response = fixture
        .request(Method::POST, "/api/v2/principals/reader/keys")
        .json(&json!({"name":"wider","access":wider}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);

    // Revoking the key ends it at once.
    let keyId = identity["credential"]["keyId"].as_str().unwrap();
    fixture
        .request(
            Method::POST,
            &format!("/api/v2/principals/reader/keys/{keyId}/revoke"),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let response = fixture
        .with(&key, Method::GET, "/api/v2/models")
        .send()
        .await
        .unwrap();
    assert_eq!(refusal(response).await, (401, "auth.keyRevoked".into()));
    // Disabling the principal ends its other keys.
    let other = fixture.issue("reader", &access).await;
    fixture
        .request(Method::POST, "/api/v2/principals/reader/disable")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let response = fixture
        .with(&other, Method::GET, "/api/v2/models")
        .send()
        .await
        .unwrap();
    assert_eq!(refusal(response).await.1, "auth.principalDisabled");
    fixture.stop().await;
}

#[tokio::test]
async fn browserSessionsEndWithTheirKeyAndCannotIssueKeys() {
    let fixture = Fixture::new(false).await;
    // The session opens with its own key so the fixture key outlives it.
    let sessionKey = ownerKey(&fixture.service).await;
    let login = fixture
        .with(&sessionKey, Method::POST, "/api/v2/auth")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let cookie = login
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let login: Value = login.json().await.unwrap();
    validate("BrowserLogin", &login).unwrap();
    assert_eq!(login["identity"]["credential"]["kind"], "browser");
    let csrf = login["csrfToken"].as_str().unwrap();
    let browser = |method: Method, path: &str| {
        fixture
            .client
            .request(method, format!("{}{path}", fixture.url))
            .header("Cookie", &cookie)
            .header("Armillary-Protocol", "2.0")
            .header("X-CSRF-Token", csrf)
    };
    let access = json!({"scopes":["models:read"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"ids","ids":[]},"workspaces":{"kind":"ids","ids":[]}}});
    let response = browser(Method::POST, "/api/v2/principals/owner/keys")
        .json(&json!({"name":"fromBrowser","access":access}))
        .send()
        .await
        .unwrap();
    let issued: Value = response.error_for_status().unwrap().json().await.unwrap();
    let issued = issued["secret"].as_str().unwrap();
    // The session lists principals with the key's access.
    assert!(
        browser(Method::GET, "/api/v2/principals")
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    // Revoking the key behind the session ends the session.
    let keyId = login["identity"]["credential"]["keyId"].as_str().unwrap();
    fixture
        .request(
            Method::POST,
            &format!("/api/v2/principals/owner/keys/{keyId}/revoke"),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let response = browser(Method::GET, "/api/v2/auth").send().await.unwrap();
    assert_eq!(refusal(response).await, (401, "auth.keyRevoked".into()));
    // A key the session issued outlives it.
    let response = fixture
        .client
        .get(format!("{}/api/v2/auth", fixture.url))
        .bearer_auth(issued)
        .header("Armillary-Protocol", "2.0")
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    fixture.stop().await;
}

/// Reads an event stream until `pattern` appears, or fails after `limit`.
pub(super) async fn readUntil(
    response: reqwest::Response,
    pattern: &str,
    limit: Duration,
) -> String {
    use futures_util::StreamExt;
    let mut stream = response.bytes_stream();
    let mut text = String::new();
    tokio::time::timeout(limit, async {
        while let Some(chunk) = stream.next().await {
            text.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
            if text.contains(pattern) {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{pattern} did not arrive: {text}"));
    text
}

#[tokio::test]
async fn anotherKeyOfThePrincipalReturnsItsCallAndAnotherPrincipalNeverSeesIt() {
    let fixture = Fixture::new(false).await;
    fixture.publishPool().await;
    let access = json!({"scopes":["models:read","calls:read","calls:write"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"ids","ids":[]},"workspaces":{"kind":"ids","ids":[]}}});
    for id in ["alice", "bob"] {
        fixture
            .request(Method::POST, "/api/v2/principals")
            .json(&json!({"id":id,"name":id,"access":access}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let (first, second, bob) = (
        fixture.issue("alice", &access).await,
        fixture.issue("alice", &access).await,
        fixture.issue("bob", &access).await,
    );
    let body = json!({"messages":[{"role":"user","blocks":[{"kind":"text","text":"no-tool"}]}]});
    let call = |key: &str| {
        fixture
            .with(key, Method::POST, "/api/v2/models/pool/calls")
            .header("Idempotency-Key", "rotation")
            .json(&body)
    };
    let accepted: Value = call(&first).send().await.unwrap().json().await.unwrap();
    let id = accepted["id"].as_str().unwrap().to_owned();
    // The first key is rotated out; the retry with its successor is the same call.
    let revoke = format!(
        "/api/v2/principals/alice/keys/{}/revoke",
        first.split('_').nth(2).unwrap()
    );
    fixture
        .request(Method::POST, &revoke)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let retried: Value = call(&second).send().await.unwrap().json().await.unwrap();
    assert_eq!(retried["id"], id.as_str());
    // The same idempotency key under another principal is another call.
    let other: Value = call(&bob).send().await.unwrap().json().await.unwrap();
    assert_ne!(other["id"], id.as_str());
    for path in [
        format!("/api/v2/calls/{id}"),
        format!("/api/v2/calls/{id}/events"),
    ] {
        let response = fixture.with(&bob, Method::GET, &path).send().await.unwrap();
        assert_eq!(
            refusal(response).await,
            (404, "call.notFound".into()),
            "{path}"
        );
    }
    let cancel = fixture
        .with(&bob, Method::POST, &format!("/api/v2/calls/{id}/cancel"))
        .send()
        .await
        .unwrap();
    assert_eq!(refusal(cancel).await, (404, "call.notFound".into()));
    fixture.stop().await;
}

#[tokio::test]
async fn revokingAKeyEndsTheCallAndSessionStreamsItOpened() {
    let fixture = Fixture::new(false).await;
    fixture.publishPool().await;
    let access = json!({"scopes":["models:read","calls:read","calls:write","sessions:read","sessions:write","recipes:read"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"ids","ids":["a"]}}});
    fixture
        .request(Method::POST, "/api/v2/principals")
        .json(&json!({"id":"streamer","name":"Streamer","access":access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let key = fixture.issue("streamer", &access).await;
    let keyId = key.split('_').nth(2).unwrap().to_owned();
    // The stream client has no overall deadline; each read is bounded below.
    let streaming = reqwest::Client::builder().no_proxy().build().unwrap();
    let open = |path: String| {
        streaming
            .get(format!("{}{path}", fixture.url))
            .bearer_auth(&key)
            .header("Armillary-Protocol", "2.0")
            .send()
    };
    let call: Value = fixture
        .with(&key, Method::POST, "/api/v2/models/pool/calls")
        .header("Idempotency-Key", "slow")
        .json(&json!({"messages":[{"role":"user","blocks":[{"kind":"text","text":"slow"}]}]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session: SessionView = fixture
        .with(&key, Method::POST, "/api/v2/sessions")
        .json(&json!({"recipe":{"id":"agent","revision":1},"workspaceId":"a"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let callStream = open(format!(
        "/api/v2/calls/{}/events",
        call["id"].as_str().unwrap()
    ))
    .await
    .unwrap();
    let sessionStream = open(format!("/api/v2/sessions/{}/events", session.id))
        .await
        .unwrap();
    assert!(callStream.status().is_success() && sessionStream.status().is_success());
    fixture
        .request(
            Method::POST,
            &format!("/api/v2/principals/streamer/keys/{keyId}/revoke"),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    for stream in [callStream, sessionStream] {
        let text = readUntil(stream, "auth.keyRevoked", Duration::from_secs(5)).await;
        assert!(text.contains("event: protocol.error"), "{text}");
    }
    fixture.stop().await;
}

#[tokio::test]
async fn sessionsAreReachedThroughWorkspaceAndRecipeGrants() {
    let fixture = Fixture::new(false).await;
    // Sessions are reached through workspace and Recipe grants: the guest
    // shares the owner's Session in workspace a and cannot reach the one in b.
    let shared = fixture.session("a").await;
    let theirs = fixture.session("b").await;
    let run = fixture.send(&theirs, "no-tool", "theirs").await;
    fixture
        .service
        .store
        .publishConfig(
            "recipes",
            0,
            json!({"id":"other","revision":1,"modelBinding":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":2,"maxOutputTokens":1024,"timeoutSeconds":30}}),
        )
        .await
        .unwrap();
    let access = json!({"scopes":["sessions:read","sessions:write","recipes:read"],"grants":{"models":{"kind":"ids","ids":[]},"recipes":{"kind":"ids","ids":["agent"]},"workspaces":{"kind":"ids","ids":["a"]}}});
    fixture
        .request(Method::POST, "/api/v2/principals")
        .json(&json!({"id":"guest","name":"Guest","access":access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let guest = fixture.issue("guest", &access).await;
    let get = |path: String| fixture.with(&guest, Method::GET, &path).send();
    let sessions: Value = get("/api/v2/sessions".into())
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sessions[0]["id"], shared.id.as_str());
    assert_eq!(sessions.as_array().unwrap().len(), 1);
    assert!(
        get(format!("/api/v2/sessions/{}", shared.id))
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let recipes: Value = get("/api/v2/recipes".into())
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        recipes["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|recipe| recipe["recipe"]["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["agent"]
    );
    let mut refused = Vec::new();
    for path in [
        format!("/api/v2/sessions/{}", theirs.id),
        format!("/api/v2/sessions/{}/events", theirs.id),
        format!("/api/v2/sessions/{}/jobs", theirs.id),
        format!("/api/v2/sessions/{}/crons", theirs.id),
        format!("/api/v2/runs/{}", run.id),
    ] {
        refused.push((path.clone(), refusal(get(path).await.unwrap()).await));
    }
    let create = |recipe: &str, workspace: &str| {
        fixture
            .with(&guest, Method::POST, "/api/v2/sessions")
            .json(&json!({"recipe":{"id":recipe,"revision":1},"workspaceId":workspace}))
            .send()
    };
    refused.push((
        "workspace b".into(),
        refusal(create("agent", "b").await.unwrap()).await,
    ));
    refused.push((
        "recipe other".into(),
        refusal(create("other", "a").await.unwrap()).await,
    ));
    for (what, (status, code)) in &refused {
        assert_eq!(*status, 404, "{what}: {code}");
    }
    // Inside its grants the guest creates Sessions as usual.
    let mine = create("agent", "a").await.unwrap();
    assert!(mine.status().is_success());
    let sessions: Value = get("/api/v2/sessions".into())
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sessions.as_array().unwrap().len(), 2);
    fixture.stop().await;
}
