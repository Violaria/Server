//! The JMAP mailbox driver against a small JMAP service: the session resource
//! behind a redirect, sending at most once per Message-ID, the bounds of a
//! search, and the arrivals in the inbox since a state.
use ArmillaryDrivers::{Capabilities::Jmap, HttpTransport};
use ArmillaryProtocol::ResolvedCapability;
use ArmillaryServerPorts::CapabilityDriver;
use axum::{
    Json, Router,
    extract::State,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

/// What the service holds and what it was asked.
#[derive(Default)]
struct Service {
    Base: String,
    /// The Message-IDs of the messages sent.
    Sent: Vec<String>,
    /// The method names of every call, in order.
    Calls: Vec<String>,
    /// Asked queries, by method.
    Queries: Vec<Value>,
    /// The submission is refused.
    Refuse: bool,
    /// Destroyed drafts.
    Destroyed: Vec<Value>,
    /// `Email/changes` answers `cannotCalculateChanges`.
    Lost: bool,
}
type Shared = Arc<Mutex<Service>>;

async fn WellKnown() -> Response {
    (
        StatusCode::TEMPORARY_REDIRECT,
        [(header::LOCATION, "/jmap/session")],
    )
        .into_response()
}

async fn Session(State(Service): State<Shared>) -> Json<Value> {
    let Base = Service.lock().unwrap().Base.clone();
    Json(json!({
        "apiUrl": format!("{Base}/jmap/api"),
        "downloadUrl": format!("{Base}/jmap/download/{{accountId}}/{{blobId}}/{{name}}?type={{type}}"),
        "primaryAccounts": {"urn:ietf:params:jmap:mail": "a"},
        "username": "sender@local.internal",
    }))
}

fn Answer(Service: &mut Service, Name: &str, Arguments: &Value) -> Value {
    Service.Calls.push(Name.to_owned());
    match Name {
        "Identity/get" => json!({"list": [
            {"id": "other", "email": "other@local.internal", "name": ""},
            {"id": "own", "email": "sender@local.internal", "name": "Sender"},
        ]}),
        "Mailbox/get" => json!({"list": [
            {"id": "in", "name": "Inbox", "role": "inbox"},
            {"id": "dr", "name": "Drafts", "role": "drafts"},
            {"id": "se", "name": "Sent", "role": "sent"},
        ]}),
        "Email/query" => {
            Service.Queries.push(Arguments.clone());
            let Wanted = Arguments["filter"]["conditions"][0]["header"][1].as_str();
            let Found = Wanted.is_some_and(|Id| Service.Sent.iter().any(|Sent| Sent == Id));
            json!({"ids": if Found { json!(["e1"]) } else { json!([]) }})
        }
        "Email/get" if Arguments["#ids"].is_object() => {
            // The ids of the query before it: the earlier message, if any.
            let Found = Service.Calls.len() >= 2
                && Service.Queries.last().is_some_and(|Query| {
                    Query["filter"]["conditions"][0]["header"][1]
                        .as_str()
                        .is_some_and(|Id| Service.Sent.iter().any(|Sent| Sent == Id))
                });
            json!({"list": if Found { json!([{"id": "e1", "threadId": "t1"}]) } else { json!([]) }})
        }
        "Email/get" if Arguments["ids"] == json!([]) => json!({"state": "s1", "list": []}),
        "Email/get" => json!({"list": [
            {"id": "n1", "threadId": "t5", "mailboxIds": {"in": true}, "subject": "Arrived",
             "from": [{"email": "operator@local.internal"}], "keywords": {}},
            {"id": "n2", "threadId": "t6", "mailboxIds": {"se": true}, "subject": "Copy",
             "from": [{"email": "sender@local.internal"}], "keywords": {"$seen": true}},
        ]}),
        "Email/changes" => json!({"oldState": Arguments["sinceState"], "newState": "s2",
            "hasMoreChanges": false, "created": ["n1", "n2"], "updated": [], "destroyed": []}),
        "Email/set" if Arguments["destroy"].is_array() => {
            Service.Destroyed.push(Arguments["destroy"].clone());
            json!({"destroyed": Arguments["destroy"]})
        }
        "Email/set" => {
            let Id = Arguments["create"]["m"]["messageId"][0]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if !Service.Refuse {
                Service.Sent.push(Id);
            }
            json!({"created": {"m": {"id": "e2", "threadId": "t2"}}})
        }
        "EmailSubmission/set" if Service.Refuse => {
            json!({"notCreated": {"s": {"type": "forbiddenToSend", "description": "limit reached"}}})
        }
        "EmailSubmission/set" => json!({"created": {"s": {"id": "sub"}}}),
        _ => json!({}),
    }
}

async fn Api(State(Service): State<Shared>, Json(Request): Json<Value>) -> Json<Value> {
    let mut Service = Service.lock().unwrap();
    let mut Responses = Vec::new();
    for Call in Request["methodCalls"].as_array().unwrap() {
        let Name = Call[0].as_str().unwrap();
        if Name == "Email/changes" && Service.Lost {
            Service.Calls.push(Name.to_owned());
            Responses.push(json!(["error", {"type": "cannotCalculateChanges"}, Call[2]]));
            continue;
        }
        let Body = Answer(&mut Service, Name, &Call[1]);
        Responses.push(json!([Name, Body, Call[2]]));
    }
    Json(json!({"methodResponses": Responses, "sessionState": "x"}))
}

struct Fixture {
    Service: Shared,
    Driver: Jmap,
    Resolved: ResolvedCapability,
    _Secret: tempfile::TempDir,
}

impl Fixture {
    async fn New() -> Self {
        let Service: Shared = Arc::default();
        let App = Router::new()
            .route("/.well-known/jmap", get(WellKnown))
            .route("/jmap/session", get(Session))
            .route("/jmap/api", post(Api))
            .with_state(Service.clone());
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Base = format!("http://{}", Listener.local_addr().unwrap());
        Service.lock().unwrap().Base = Base.clone();
        tokio::spawn(async move {
            axum::serve(Listener, App).await.unwrap();
        });
        let Secret = tempfile::tempdir().unwrap();
        let Path = Secret.path().join("mail");
        std::fs::write(&Path, "sender@local.internal:secret").unwrap();
        std::fs::set_permissions(&Path, std::os::unix::fs::PermissionsExt::from_mode(0o600))
            .unwrap();
        let Transport = HttpTransport::New(BTreeMap::from([("mail".to_owned(), Path)])).unwrap();
        let Resolved = serde_json::from_value(json!({
            "Capability":{"Id":"Mail.Box","Revision":1,"Version":"1.0.0","InputSchema":{"type":"object","minProperties":1,"maxProperties":1},"OutputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"Streaming":false,"SideEffect":"None"},
            "Binding":{"Id":"Sender","Revision":1,"Capability":{"Id":"Mail.Box"},"Instance":{"Id":"i"},"Parameters":{},"TimeoutSeconds":5,"MaxOutputBytes":65536},
            "Instance":{"Id":"i","Revision":1,"Driver":"JMAP","Endpoint":Base,"ResourceGroup":"g","MaxConcurrency":1,"Parameters":{},"SecretRef":"mail"},
            "DriverDigest":"d"
        }))
        .unwrap();
        Self {
            Service,
            Driver: Jmap {
                Transport: Arc::new(Transport),
            },
            Resolved,
            _Secret: Secret,
        }
    }
    async fn Ask(&self, Input: Value) -> ArmillaryServerPorts::Result<Value> {
        self.Driver
            .InvokeService(&CancellationToken::new(), &self.Resolved, "w", &Input)
            .await
            .map(|Output| Output.Data)
    }
    fn Calls(&self, Name: &str) -> usize {
        self.Service
            .lock()
            .unwrap()
            .Calls
            .iter()
            .filter(|Call| *Call == Name)
            .count()
    }
}

fn Message() -> Value {
    json!({"Send": {
        "MessageId": "call-1@armillary",
        "To": ["operator@local.internal"],
        "Subject": "Report",
        "Body": "Done.",
    }})
}

#[tokio::test]
async fn AMessageIsSentOnceHoweverOftenItsCallIsRepeated() {
    let Fixture = Fixture::New().await;
    let First = Fixture.Ask(Message()).await.unwrap();
    assert_eq!(First["Existing"], false);
    assert_eq!(First["Id"], "e2");
    assert_eq!(First["ThreadId"], "t2");
    // The binding names no identity: the account's own address sends.
    assert_eq!(
        First["From"],
        json!({"Email": "sender@local.internal", "Name": "Sender"})
    );
    let Again = Fixture.Ask(Message()).await.unwrap();
    assert_eq!(Again["Existing"], true);
    assert_eq!(Again["Id"], "e1");
    assert_eq!(Again["MessageId"], "call-1@armillary");
    assert_eq!(Fixture.Calls("EmailSubmission/set"), 1);
}

#[tokio::test]
async fn ARefusedMessageLeavesNoDraftSoARetrySendsAnew() {
    let Fixture = Fixture::New().await;
    Fixture.Service.lock().unwrap().Refuse = true;
    let Error = Fixture.Ask(Message()).await.unwrap_err();
    assert!(Error.Message.contains("limit reached"), "{Error:?}");
    assert_eq!(Fixture.Service.lock().unwrap().Destroyed, [json!(["e2"])]);
    Fixture.Service.lock().unwrap().Refuse = false;
    let Retry = Fixture.Ask(Message()).await.unwrap();
    assert_eq!(Retry["Existing"], false);
}

#[tokio::test]
async fn AMessageNeedsARecipientAndACallOneOperation() {
    let Fixture = Fixture::New().await;
    let Error = Fixture
        .Ask(json!({"Send": {"MessageId": "m@a", "To": [], "Body": "x"}}))
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Capability.Input");
    for Input in [
        json!({}),
        json!({"Send": {}, "Search": {}}),
        json!({"Delete": {}}),
    ] {
        assert_eq!(
            Fixture.Ask(Input).await.unwrap_err().Code,
            "Capability.Input"
        );
    }
    assert_eq!(Fixture.Calls("EmailSubmission/set"), 0);
}

#[tokio::test]
async fn ASearchAsksForAtMostTwentyMessages() {
    let Fixture = Fixture::New().await;
    for (Asked, Limit) in [(json!(500), 20), (json!(0), 1), (Value::Null, 10)] {
        let mut Search = json!({"Folder": "inbox", "Unread": true});
        if !Asked.is_null() {
            Search["Limit"] = Asked;
        }
        Fixture.Ask(json!({"Search": Search})).await.unwrap();
        let Query = Fixture.Service.lock().unwrap().Queries.pop().unwrap();
        assert_eq!(Query["limit"], Limit);
        assert_eq!(
            Query["filter"],
            json!({"operator": "AND", "conditions": [{"inMailbox": "in"}, {"notKeyword": "$seen"}]})
        );
    }
    let Error = Fixture
        .Ask(json!({"Search": {"Folder": "Archive"}}))
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Mail.NotFound");
}

#[tokio::test]
async fn AWatchStartsFromTheCurrentStateAndSeesOnlyArrivalsInTheInbox() {
    let Fixture = Fixture::New().await;
    let Start = Fixture.Ask(json!({"Changes": {}})).await.unwrap();
    assert_eq!(Start, json!({"State": "s1", "Messages": []}));
    let Next = Fixture
        .Ask(json!({"Changes": {"Since": "s1"}}))
        .await
        .unwrap();
    assert_eq!(Next["State"], "s2");
    let Messages = Next["Messages"].as_array().unwrap();
    assert_eq!(Messages.len(), 1);
    assert_eq!(Messages[0]["Id"], "n1");
    assert_eq!(Messages[0]["Subject"], "Arrived");
    // A state the service has forgotten starts over from the current one.
    Fixture.Service.lock().unwrap().Lost = true;
    let Reset = Fixture
        .Ask(json!({"Changes": {"Since": "s0"}}))
        .await
        .unwrap();
    assert_eq!(Reset, json!({"State": "s1", "Messages": [], "Reset": true}));
}
