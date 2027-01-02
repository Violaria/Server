//! A session that watches and operates a computer's screen: the grants it
//! needs, the picture its model receives and what it learns from a refusal.
use super::DeviceFixture::*;
use ArmillaryProtocol::*;
use serde_json::{Value, json};
use std::sync::atomic::Ordering;

struct Desk {
    Node: FakeDevice,
    Computer: String,
    Screen: String,
}
/// A node with a computer that is known by name only.
async fn Desk(Fixture: &Fixture) -> Desk {
    Arranged(Fixture, json!({})).await
}
async fn Arranged(Fixture: &Fixture, Settings: Value) -> Desk {
    let Store = &Fixture.Host.Store;
    let Computer = Store.RegisterScreenDevice(Owner.Owner(), "desk").await;
    Placed(Fixture, Settings, Computer.unwrap().Id).await
}
/// A device that runs the client, with the registration of its screens.
async fn Joined(Fixture: &Fixture, Name: &str) -> (String, FakeDevice, String) {
    let Registration = ArmillaryServerPorts::Id();
    let mut Reported = Capabilities(&[], None, false, "1");
    Reported.ScreenRegistration = Some(Registration.clone());
    let View = Fixture
        .Host
        .JoinDevice(
            &Owner,
            &DeviceJoin {
                Name: Name.into(),
                Platform: DevicePlatform::Linux,
                Rejoin: None,
                Capabilities: Some(Reported),
            },
        )
        .await
        .unwrap()
        .Device;
    let Node = Fixture.Connect(&View).await;
    (View.Id, Node, Registration)
}
async fn Placed(Fixture: &Fixture, Settings: Value, Computer: String) -> Desk {
    let (Id, Node, Registration) = Joined(Fixture, "node").await;
    let Store = &Fixture.Host.Store;
    let Part = |Driver: &str| json!({"Driver":Driver,"Endpoint":"one","Settings":{}});
    let Target = json!({"DeviceId":Computer,"NodeId":Id,"Configuration":{
        "TargetId":"screen-new","BindingRevision":1,"Revision":0,"Name":"Main",
        "Source":{"Driver":"Capture","Endpoint":"one","Settings":Settings},"Input":Part("None"),"Extras":[]}});
    let Target = Store
        .AssignScreen(
            Owner.Owner(),
            serde_json::from_value(Target).unwrap(),
            &Registration,
        )
        .await
        .unwrap();
    let Input = json!({"DeviceId":Computer,"NodeId":Id,"Revision":0,"Input":Part("Keys")});
    Store
        .AssignScreenInput(
            Owner.Owner(),
            serde_json::from_value(Input).unwrap(),
            &Registration,
        )
        .await
        .unwrap();
    Desk {
        Node,
        Computer,
        Screen: Target.Configuration.TargetId,
    }
}
/// A session whose model reads images and may use the screen tools.
async fn Session(Fixture: &Fixture, Name: &str, Grants: Value) -> String {
    let Known = Fixture
        .Host
        .Store
        .LatestConfig("Bindings", "eyes")
        .await
        .is_ok();
    if !Known {
        let Binding = json!({"Id":"eyes","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat","ImageInput"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}});
        Fixture
            .Host
            .PublishConfig(&Owner, "Bindings", 0, Binding)
            .await
            .unwrap();
        super::ModelRoutes::Single(&Fixture.Host.Store, "eyes", 1).await;
    }
    let Recipe = json!({"Id":Name,"Revision":1,"ModelRoute":{"Id":"eyes"},"Prompts":{"System":{"Mode":"None"}},
        "Permissions":{"AllowedTools":["ListScreens","ScreenObserve","ScreenListen","ScreenOperate"],"RequireApproval":[]},
        "Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"TimeoutSeconds":60},"Devices":Grants});
    Fixture
        .Host
        .PublishConfig(&Owner, "Recipes", 0, Recipe)
        .await
        .unwrap();
    Fixture.Session(Name).await
}
async fn Start(Fixture: &Fixture, Session: &str, Steps: &[Value]) -> String {
    let Input = json!({ "Input": json!({ "Steps": Steps }).to_string() });
    Fixture
        .Host
        .StartRun(
            &Owner,
            Session,
            &ArmillaryServerPorts::Id(),
            serde_json::from_value(Input).unwrap(),
        )
        .await
        .unwrap()
        .Id
}
fn Look(Screen: &str) -> Value {
    json!({"Tool":"ScreenObserve","Arguments":{"Screen":Screen}})
}
fn Click(Screen: &str) -> Value {
    json!({"Tool":"ScreenOperate","Arguments":{"Screen":Screen,"ObservationId":"$Last",
        "Action":{"Kind":"Click","Point":{"X":40,"Y":20},"Button":"Left"}}})
}
/// The screen calls the node received, by name.
fn Received(Desk: &Desk) -> Vec<ToolCall> {
    let Calls = Desk.Node.State.Calls.lock().unwrap();
    Calls.iter().filter_map(|Call| Call.Call.clone()).collect()
}

#[tokio::test]
async fn ANamedComputerIsWatchedAndOperatedStepByStep() {
    let Fixture = Fixture::New(8).await;
    let Desk = Desk(&Fixture).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch","Operate"]}]);
    let Session = Session(&Fixture, "Operator", Grants).await;
    let List = json!({"Tool":"ListScreens","Arguments":{}});
    let Steps = [
        List,
        Look(&Desk.Screen),
        Click(&Desk.Screen),
        Click(&Desk.Screen),
    ];
    let Run = Start(&Fixture, &Session, &Steps).await;

    let Result = Fixture.Result(&Session, &Run, "ScreenOperate").await;
    assert_eq!(Result["IsError"], false, "{Result}");
    assert_eq!(Result["Content"]["Delivered"], true);
    assert_eq!(Result["Content"]["Loop"]["Steps"], 2, "{Result}");
    let Listed = Fixture.Result(&Session, &Run, "ListScreens").await;
    let Listed = &Listed["Content"]["Screens"][0];
    assert_eq!(Listed["Computer"], "desk", "{Listed}");
    assert_eq!(
        (&Listed["Operate"], &Listed["Online"]),
        (&json!(true), &json!(true))
    );

    let Calls = Received(&Desk);
    let Names: Vec<_> = Calls.iter().map(|Call| Call.Name.as_str()).collect();
    assert_eq!(
        Names,
        ["ScreenCapture", "ScreenOperation", "ScreenOperation"]
    );
    assert_eq!(Calls[0].Arguments["Readable"], true);
    for Call in &Calls[1..] {
        ArmillaryProtocol::ValidateDocument("ScreenOperation", &Call.Arguments).unwrap();
    }
    // Each answer is looked at once, by the request right after it.
    let Requests = Fixture.Requests.lock().unwrap().clone();
    let Pictures: Vec<_> = Requests
        .iter()
        .map(|Body| Body.to_string().matches("data:image/jpeg").count())
        .collect();
    assert_eq!(Pictures, [0, 0, 1, 1, 1]);
    Fixture.Stop().await;
}

#[tokio::test]
async fn WatchingAloneOperatesNothingAndEveryDeviceNamesNoScreen() {
    let Fixture = Fixture::New(8).await;
    let Desk = Desk(&Fixture).await;
    let Watch = json!([{"Device":Desk.Computer,"Abilities":["Watch"]}]);
    let Watcher = Session(&Fixture, "Watcher", Watch).await;
    let Run = Start(
        &Fixture,
        &Watcher,
        &[Look(&Desk.Screen), Click(&Desk.Screen)],
    )
    .await;
    let Result = Fixture.Result(&Watcher, &Run, "ScreenOperate").await;
    assert_eq!(Code(&Result["Content"]), "Phone.Denied");
    assert_eq!(Received(&Desk).len(), 1);

    let Every = json!([{"Device":"*","Abilities":["Commands","Watch","Operate"]}]);
    let Other = Session(&Fixture, "Every", Every).await;
    let Run = Start(&Fixture, &Other, &[Look(&Desk.Screen)]).await;
    let Result = Fixture.Result(&Other, &Run, "ScreenObserve").await;
    assert_eq!(Code(&Result["Content"]), "Phone.Denied");
    assert_eq!(Received(&Desk).len(), 1);
    Fixture.Stop().await;
}

#[tokio::test]
async fn ARefusalIsToldAndAnUnknownOutcomeWaitsForAPerson() {
    let Fixture = Fixture::New(8).await;
    let Desk = Desk(&Fixture).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch","Operate"]}]);
    let Session = Session(&Fixture, "Careful", Grants).await;
    let Steps = [Look(&Desk.Screen), Click(&Desk.Screen)];
    let Refuse = |Fault: Value| *Desk.Node.State.Refusal.lock().unwrap() = Some(Fault);

    Refuse(json!({"Code":"Phone.Protected","Message":"held at /dev/one"}));
    let Run = Start(&Fixture, &Session, &Steps).await;
    let Result = Fixture.Result(&Session, &Run, "ScreenOperate").await;
    assert_eq!(Code(&Result["Content"]), "Phone.Protected");
    assert!(!Result.to_string().contains("/dev/one"));

    Refuse(json!({"Code":"Phone.Offline","Message":"lost","Unknown":true}));
    let Run = Start(&Fixture, &Session, &Steps).await;
    let Deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let State = Fixture.Host.Run(&Owner, &Run).await.unwrap().State;
        if State == RunState::ReconcileRequired {
            break;
        }
        assert!(tokio::time::Instant::now() < Deadline, "{State:?}");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(Received(&Desk).len(), 4);
    Fixture.Stop().await;
}

#[tokio::test]
async fn ATransientPictureReachesTheModelAlone() {
    let Fixture = Fixture::New(8).await;
    let Desk = Arranged(&Fixture, json!({"FrameRetention":"Transient"})).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch"]}]);
    let Session = Session(&Fixture, "Passing", Grants).await;
    let Run = Drive(&Fixture, &Session).await;
    let Seen = Step(&Fixture, &Run, &Named("1", &Look(&Desk.Screen))).await;
    assert!(Seen.Jpeg.is_some());
    assert!(Seen.Result.unwrap().Content.get("Picture").is_none());
    let Cleared = Fixture.Host.Store.ClearScreenPictures(&Session).await;
    assert_eq!(Cleared.unwrap().Count, 0);
    Fixture.Stop().await;
}

/// One step of a driven Run, asked for until it is settled.
async fn Step(Fixture: &Fixture, Run: &str, Call: &ToolCall) -> RunStepView {
    for _ in 0..4 {
        let View = Fixture.Host.StepRun(&Owner, Run, Call).await.unwrap();
        if View.Result.is_some() {
            return View;
        }
    }
    panic!("The step did not settle");
}
fn Named(Id: &str, Tool: &Value) -> ToolCall {
    ToolCall {
        Id: Id.into(),
        Name: Tool["Tool"].as_str().unwrap().into(),
        Arguments: Tool["Arguments"].clone(),
    }
}
#[tokio::test]
async fn AnExternalClientDrivesARunWithoutAModel() {
    let Fixture = Fixture::New(8).await;
    let Desk = Desk(&Fixture).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch","Operate"]}]);
    let Session = Session(&Fixture, "Driven", Grants).await;
    let Driven = json!({"Input":"An external client","Driven":true});
    let Run = Fixture
        .Host
        .StartRun(
            &Owner,
            &Session,
            "drive",
            serde_json::from_value(Driven).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(Run.Driven, Some(true));

    let Seen = Step(&Fixture, &Run.Id, &Named("1", &Look(&Desk.Screen))).await;
    let Frame = Seen.Result.unwrap();
    assert!(!Frame.IsError, "{Frame:?}");
    assert!(Seen.Jpeg.unwrap().starts_with("/9j/"));
    let mut Click = Named("2", &Click(&Desk.Screen));
    Click.Arguments["ObservationId"] = Frame.Content["ObservationId"].clone();
    let Clicked = Step(&Fixture, &Run.Id, &Click).await;
    assert_eq!(Clicked.Result.as_ref().unwrap().Content["Delivered"], true);
    // The same step sent again reads its result and repeats nothing.
    let Again = Step(&Fixture, &Run.Id, &Click).await;
    assert_eq!(Again.Result, Clicked.Result);
    assert_eq!(Received(&Desk).len(), 2);
    // A tool the Recipe does not allow is refused like a model's call.
    let Shell = json!({"Tool":"Bash","Arguments":{"Command":"true"}});
    let Refused = Step(&Fixture, &Run.Id, &Named("3", &Shell)).await;
    assert!(Refused.Result.unwrap().IsError);

    Fixture.Host.FinishRun(&Owner, &Run.Id).await.unwrap();
    let Deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while Fixture.Host.Run(&Owner, &Run.Id).await.unwrap().State != RunState::Completed {
        assert!(tokio::time::Instant::now() < Deadline);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let Late = Fixture.Host.StepRun(&Owner, &Run.Id, &Click).await;
    assert_eq!(Late.unwrap_err().Code, "Run.StepsEnded");
    assert!(Fixture.Requests.lock().unwrap().is_empty());
    Fixture.Stop().await;
}

async fn Drive(Fixture: &Fixture, Session: &str) -> String {
    let Driven = json!({"Input":"An external client","Driven":true});
    let Request = serde_json::from_value(Driven).unwrap();
    let Key = ArmillaryServerPorts::Id();
    let Run = Fixture.Host.StartRun(&Owner, Session, &Key, Request).await;
    Run.unwrap().Id
}
#[tokio::test]
async fn AnAllowanceEndsOperationAndPicturesAreDeletedOnRequest() {
    use ArmillaryStore::ScreenActivity::Listen;
    use std::time::Duration;
    let Fixture = Fixture::New(8).await;
    let Desk = Desk(&Fixture).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch","Operate"]}]);
    let Session = Session(&Fixture, "Timed", Grants).await;
    let Store = &Fixture.Host.Store;
    let Me = Owner.Owner();
    let Limit = |Revision: u64| ScreenTimeUpdate {
        ExpectedRevision: Revision,
        WeekMinutes: Some(10),
        SessionMinutes: None,
    };
    Store.SetScreenTime(Me, &Limit(0)).await.unwrap();
    let Stale = Store.SetScreenTime(Me, &Limit(0)).await.unwrap_err();
    assert_eq!(Stale.Code, "ScreenTime.RevisionConflict");

    let Run = Drive(&Fixture, &Session).await;
    let Look = |Id: &str| Named(Id, &Look(&Desk.Screen));
    let Early = Step(&Fixture, &Run, &Look("1")).await.Result.unwrap();
    assert!(Early.Content.get("Allowance").is_none(), "{Early:?}");
    assert!(Early.Content["Picture"]["Id"].is_string());

    let Minutes = |Count: u64| Duration::from_secs(60 * Count);
    Store
        .ChargeScreenTime(Me, &Session, Listen, Minutes(6))
        .await
        .unwrap();
    let Warned = Step(&Fixture, &Run, &Look("2")).await.Result.unwrap();
    assert_eq!(Warned.Content["Allowance"]["Scope"], "Week", "{Warned:?}");

    Store
        .ChargeScreenTime(Me, &Session, Listen, Minutes(4))
        .await
        .unwrap();
    let Refused = Step(&Fixture, &Run, &Look("3")).await.Result.unwrap();
    assert_eq!(Code(&Refused.Content), "ScreenTime.Exhausted");
    assert_eq!(Received(&Desk).len(), 2);
    // Listing the screens costs nothing.
    let List = json!({"Tool":"ListScreens","Arguments":{}});
    let Listed = Step(&Fixture, &Run, &Named("4", &List)).await;
    assert!(!Listed.Result.unwrap().IsError);

    let Picture = Early.Content["Picture"]["Id"].as_str().unwrap();
    Store.Artifact(&Session, Picture).await.unwrap();
    let Cleared = Store.ClearScreenPictures(&Session).await.unwrap();
    assert!(Cleared.Count >= 1);
    let Gone = Store.Artifact(&Session, Picture).await.unwrap_err();
    assert_eq!(Gone.Code, "Artifact.NotFound");
    assert_eq!(Store.ClearScreenPictures(&Session).await.unwrap().Count, 0);
    Fixture.Host.FinishRun(&Owner, &Run).await.unwrap();
    Fixture.Stop().await;
}

#[tokio::test]
async fn EndingTheWorkOnAComputerCancelsTheRunsThatUseIt() {
    let Fixture = Fixture::New(8).await;
    let Desk = Desk(&Fixture).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch"]}]);
    let Session = Session(&Fixture, "Ended", Grants).await;
    let Run = Drive(&Fixture, &Session).await;
    let End = async || {
        let Ended = Fixture.Host.EndDeviceWork(&Owner, &Desk.Computer).await;
        Ended.unwrap().Runs
    };
    assert!(End().await.is_empty());
    Step(&Fixture, &Run, &Named("1", &Look(&Desk.Screen))).await;
    assert_eq!(End().await, std::slice::from_ref(&Run));
    let Deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while Fixture.Host.Run(&Owner, &Run).await.unwrap().State != RunState::Cancelled {
        assert!(tokio::time::Instant::now() < Deadline);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(End().await.is_empty());
    Fixture.Stop().await;
}

#[tokio::test]
async fn WhatAComputerPlaysBecomesARecordingOfTheSession() {
    let Fixture = Fixture::New(8).await;
    let Desk = Desk(&Fixture).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch"]}]);
    let Session = Session(&Fixture, "Listener", Grants).await;
    let Listen = json!({"Tool":"ScreenListen","Arguments":{"Screen":Desk.Screen,"Seconds":6}});
    let Run = Start(&Fixture, &Session, &[Listen]).await;
    let Result = Fixture.Result(&Session, &Run, "ScreenListen").await;
    assert_eq!(Result["Content"]["Peak"], 0.25, "{Result}");
    // One recording, taken in two pieces.
    let Calls = Received(&Desk);
    let Pieces: Vec<_> = Calls
        .iter()
        .map(|Call| Call.Arguments["Seconds"].as_u64().unwrap())
        .collect();
    assert_eq!(Pieces, [4, 2]);
    assert!(Calls[0].Arguments.get("Recording").is_none());
    assert!(Calls[1].Arguments["Recording"].is_string());
    let Id = Result["Content"]["ArtifactId"].as_str().unwrap();
    let (Kept, _) = Fixture.Host.Store.Artifact(&Session, Id).await.unwrap();
    assert_eq!(Kept.MediaType, "audio/wav");
    assert_eq!(Kept.Size, (6 * 192_000 + 44).to_string());
    Fixture.Stop().await;
}

#[tokio::test]
async fn TextBeyondAsciiIsPastedWhereTheClientRuns() {
    let Fixture = Fixture::New(8).await;
    let (Computer, Client, _) = Joined(&Fixture, "desk").await;
    let Desk = Placed(&Fixture, json!({}), Computer).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch","Operate"]}]);
    let Session = Session(&Fixture, "Writer", Grants).await;
    let Type = json!({"Tool":"ScreenOperate","Arguments":{"Screen":Desk.Screen,"ObservationId":"$Last",
        "Action":{"Kind":"Type","Text":"你好"}}});
    let Run = Start(&Fixture, &Session, &[Look(&Desk.Screen), Type]).await;
    let Result = Fixture.Result(&Session, &Run, "ScreenOperate").await;
    assert_eq!(Result["Content"]["Delivered"], true, "{Result}");
    let Copied = Client.State.Calls.lock().unwrap()[0].Call.clone().unwrap();
    assert_eq!(Copied.Name, "ScreenClipboard");
    ArmillaryProtocol::ValidateDocument("ScreenClipboard", &Copied.Arguments).unwrap();
    assert_eq!(Copied.Arguments["Text"], "你好");
    let Sent = Received(&Desk).pop().unwrap();
    let Pasted = json!({"Kind":"Key","Name":"Ctrl+V"});
    assert_eq!(Sent.Arguments["Step"]["Action"], Pasted);
    Fixture.Stop().await;
}

#[tokio::test]
async fn HardwareTypesPastAnInputMethod() {
    let Fixture = Fixture::New(8).await;
    let (Computer, Client, _) = Joined(&Fixture, "desk").await;
    let Desk = Placed(&Fixture, json!({}), Computer).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch","Operate"]}]);
    let Session = Session(&Fixture, "Writer", Grants).await;
    let Type = json!({"Tool":"ScreenOperate","Arguments":{"Screen":Desk.Screen,"ObservationId":"$Last",
        "Action":{"Kind":"Type","Text":"Hello, (2+3)"}}});
    let Typed = json!({"Kind":"Type","Text":"Hello, (2+3)"});
    let Pasted = json!({"Kind":"Key","Name":"Ctrl+V"});
    for (Composes, Expected) in [(false, Typed), (true, Pasted)] {
        Client.State.Composes.store(Composes, Ordering::SeqCst);
        let Run = Start(&Fixture, &Session, &[Look(&Desk.Screen), Type.clone()]).await;
        let Result = Fixture.Result(&Session, &Run, "ScreenOperate").await;
        assert_eq!(Result["Content"]["Delivered"], true, "{Result}");
        let Sent = Received(&Desk).pop().unwrap();
        assert_eq!(Sent.Arguments["Step"]["Action"], Expected);
    }
    let Asked = Client.State.Calls.lock().unwrap().clone();
    for Call in Asked.into_iter().filter_map(|Call| Call.Call) {
        ArmillaryProtocol::ValidateDocument(&Call.Name, &Call.Arguments).unwrap();
    }
    Fixture.Stop().await;
}

#[tokio::test]
async fn AComputerShowsAndOperatesItselfWithoutHardware() {
    let Fixture = Fixture::New(8).await;
    let (Computer, Node, _) = Joined(&Fixture, "desk").await;
    let Other = Joined(&Fixture, "other").await;
    let Part = |Driver: &str| json!({"Driver":Driver,"Endpoint":"one","Settings":{}});
    let Screen = |Device: &str| -> ScreenAssignment {
        serde_json::from_value(json!({"DeviceId":Device,"NodeId":Computer,"Configuration":{
            "TargetId":"screen-new","BindingRevision":1,"Revision":0,"Name":"Main",
            "Source":Part("Desktop"),"Input":Part("ReadOnly"),"Extras":[]}}))
        .unwrap()
    };
    let Input = |Device: &str| -> ScreenInput {
        serde_json::from_value(
            json!({"DeviceId":Device,"NodeId":Computer,"Revision":0,"Input":Part("System")}),
        )
        .unwrap()
    };
    // The system of one computer neither shows nor operates another one.
    let Host = &Fixture.Host.Workspace;
    let Store = &Fixture.Host.Store;
    let Foreign = Host.AssignScreen(&Owner, Screen(&Other.0)).await;
    assert_eq!(Foreign.unwrap_err().Code, "Phone.Denied");
    let Foreign = Host.AssignScreenInput(&Owner, Input(&Other.0)).await;
    assert_eq!(Foreign.unwrap_err().Code, "Phone.Denied");

    let Screen = Host.AssignScreen(&Owner, Screen(&Computer)).await.unwrap();
    assert!(Screen.Placement.is_none(), "nothing operates it yet");
    let Input = Host.AssignScreenInput(&Owner, Input(&Computer)).await;
    assert_eq!(Input.unwrap().Revision, 1);
    let Known = Store.ScreenTargets(Owner.Owner()).await.unwrap();
    let Place = Known.Targets[0].Placement.clone().unwrap();
    assert_eq!(
        (Place.InputRevision, Place.Area.unwrap().Left),
        (1, 500_000)
    );
    let Saved = Host.AssignScreen(&Owner, Screen).await.unwrap();
    assert!(Saved.Placement.is_some());

    // Text goes in as it is, and the clipboard stays as the person left it.
    let Grants = json!([{"Device":Computer,"Abilities":["Watch","Operate"]}]);
    let Session = Session(&Fixture, "Writer", Grants).await;
    let Screen = Saved.Configuration.TargetId;
    let Type = json!({"Tool":"ScreenOperate","Arguments":{"Screen":Screen,"ObservationId":"$Last",
        "Action":{"Kind":"Type","Text":"你好"}}});
    let Run = Start(&Fixture, &Session, &[Look(&Screen), Type]).await;
    let Result = Fixture.Result(&Session, &Run, "ScreenOperate").await;
    assert_eq!(Result["Content"]["Delivered"], true, "{Result}");
    let Calls = Node.State.Calls.lock().unwrap().clone();
    let Calls: Vec<_> = Calls.into_iter().filter_map(|Call| Call.Call).collect();
    assert!(Calls.iter().all(|Call| Call.Name != "ScreenClipboard"));
    let Sent = &Calls.last().unwrap().Arguments["Step"]["Action"];
    assert_eq!(*Sent, json!({"Kind":"Type","Text":"你好"}));

    // A confirmation of the system is told as such.
    *Node.State.Refusal.lock().unwrap() =
        Some(json!({"Code":"Phone.Offline","Message":"Screen unavailable: Protected"}));
    let Run = Start(&Fixture, &Session, &[Look(&Screen), Click(&Screen)]).await;
    let Result = Fixture.Result(&Session, &Run, "ScreenOperate").await;
    assert_eq!(Code(&Result["Content"]), "Phone.Protected");
    assert!(Result.to_string().contains("administrator"), "{Result}");
    Fixture.Stop().await;
}

/// A speech model that takes video, played by the test. Returns its end of
/// the connection, the microphone and the call.
async fn Watching(
    Fixture: &Fixture,
    Session: &str,
) -> (
    tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    tokio::sync::mpsc::Sender<ArmillaryServerCore::VoiceInbound>,
    tokio::task::JoinHandle<ArmillaryServerPorts::Result<()>>,
) {
    use futures_util::{SinkExt, StreamExt};
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Publish = async |Kind: &str, Body: Value| {
        let Published = Fixture.Host.PublishConfig(&Owner, Kind, 0, Body).await;
        Published.unwrap();
    };
    Publish("Capabilities", json!({"Id":"Audio.Realtime","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"OutputSchema":{"type":"object"}})).await;
    Publish("Instances", json!({"Id":"live","Revision":1,"Driver":"Gemini","Endpoint":Endpoint,"ResourceGroup":"s","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await;
    Publish("CapabilityBindings", json!({"Id":"live","Revision":1,"Instance":{"Id":"live"},"Capability":{"Id":"Audio.Realtime"},"Model":"talker","TimeoutSeconds":60,"MaxOutputBytes":1048576,"Parameters":{}})).await;
    let Settings = json!({"Mode":"Provider","Realtime":{"Id":"live","Revision":1},"ScreenSpeed":"Default","Delegate":true});
    let Settings = serde_json::from_value(Settings).unwrap();
    let (Microphone, Heard) = tokio::sync::mpsc::channel(8);
    let (Outbound, mut Frames) = tokio::sync::mpsc::channel(256);
    tokio::spawn(async move { while Frames.recv().await.is_some() {} });
    let (Host, Session) = (Fixture.Host.clone(), Session.to_owned());
    let Call = tokio::spawn(async move {
        Host.Voice(&Owner, &Session, Settings, Heard, Outbound)
            .await
    });
    let (Stream, _) = Listener.accept().await.unwrap();
    let mut Far = tokio_tungstenite::accept_async(Stream).await.unwrap();
    Far.next().await.unwrap().unwrap();
    let Ready = json!({"setupComplete":{}}).to_string();
    Far.send(Ready.into()).await.unwrap();
    (Far, Microphone, Call)
}

#[tokio::test]
async fn ALiveCallSeesTheScreenWhenThePersonSpeaksAndWhenItAsks() {
    use futures_util::{SinkExt, StreamExt};
    use std::time::Duration;
    let Fixture = Fixture::New(8).await;
    let Desk = Desk(&Fixture).await;
    let Grants = json!([{"Device":Desk.Computer,"Abilities":["Watch"]}]);
    let Session = Session(&Fixture, "Live", Grants).await;
    let (mut Far, Microphone, Call) = Watching(&Fixture, &Session).await;
    let Frames = || Received(&Desk).len();
    let Reaches = async |Count: usize| {
        let Waiting = async {
            while Frames() < Count {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), Waiting)
            .await
            .expect("the screen is watched");
    };

    // Nothing is watched until somebody looks.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(Frames(), 0);
    let Run = Start(&Fixture, &Session, &[Look(&Desk.Screen)]).await;
    Fixture.Result(&Session, &Run, "ScreenObserve").await;
    let mut Next = async || {
        let Message = Far.next().await.unwrap().unwrap();
        serde_json::from_str::<Value>(Message.to_text().unwrap()).unwrap()
    };
    let Shown = Next().await;
    assert_eq!(Shown["realtimeInput"]["video"]["mimeType"], "image/jpeg");
    // With nobody speaking and nothing asked, no picture is taken.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(Frames(), 1);

    let Loud: Vec<u8> = (0..3200)
        .flat_map(|At| if At % 40 < 20 { 9000i16 } else { -9000 }.to_le_bytes())
        .collect();
    let Speak = ArmillaryServerCore::VoiceInbound::Audio(Loud);
    assert!(Microphone.send(Speak).await.is_ok());
    Reaches(2).await;
    // The same screen is not sent twice: only the speech went on.
    assert!(Next().await["realtimeInput"]["audio"].is_object());
    // A step refers to what its Run observed, never to these frames.
    assert_eq!(Received(&Desk)[1].Arguments["Shown"], true);

    // What the model asks for it gets, with the picture in the answer.
    let Ask = |Id: &str, Arguments: Value| {
        json!({"toolCall":{"functionCalls":[{"id":Id,"name":"Look","args":Arguments}]}})
            .to_string()
            .into()
    };
    Far.send(Ask("a", json!({"WatchSeconds":600})))
        .await
        .unwrap();
    let mut Next = async || {
        let Message = Far.next().await.unwrap().unwrap();
        serde_json::from_str::<Value>(Message.to_text().unwrap()).unwrap()
    };
    let Answer = Next().await["toolResponse"]["functionResponses"][0].take();
    assert_eq!(Answer["response"]["Shown"], true, "{Answer}");
    assert_eq!(Answer["parts"][0]["inlineData"]["mimeType"], "image/jpeg");
    Reaches(5).await;

    // Without the grant the frames stop, and the call itself goes on.
    let Recipe = Fixture.Host.Store.LatestConfig("Recipes", "Live").await;
    let Head = Recipe.unwrap();
    let Store = &Fixture.Host.Store;
    let mut Body = Store
        .Config("Recipes", &Head.Id, Head.Revision)
        .await
        .unwrap();
    let Allowed = Body["Devices"].take();
    Body["Devices"] = json!([]);
    Body["Revision"] = json!(2);
    let Publish = async |Base: u64, Body: Value| {
        let Published = Fixture.Host.PublishConfig(&Owner, "Recipes", Base, Body);
        Published.await.unwrap();
    };
    Publish(1, Body.clone()).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let Before = Frames();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(Frames(), Before);
    assert!(!Call.is_finished());

    // Ending the work on the computer ends the call that watches it.
    Body["Devices"] = Allowed;
    Body["Revision"] = json!(3);
    Publish(2, Body).await;
    let Ended = Fixture.Host.EndDeviceWork(&Owner, &Desk.Computer).await;
    assert!(Ended.unwrap().Runs.is_empty());
    tokio::time::timeout(Duration::from_secs(10), Call)
        .await
        .expect("the call ends")
        .unwrap()
        .unwrap();
    Fixture.Stop().await;
}

#[tokio::test]
async fn ALiveCallLooksAtAGrantedScreenBeforeAnyRun() {
    use futures_util::{SinkExt, StreamExt};
    for (Name, Abilities, Seen) in [
        ("Blind", json!(["Shell"]), false),
        ("Seeing", json!(["Watch"]), true),
    ] {
        let Fixture = Fixture::New(8).await;
        let Desk = Desk(&Fixture).await;
        let Grants = json!([{"Device":Desk.Computer,"Abilities":Abilities}]);
        let Session = Session(&Fixture, Name, Grants).await;
        let (mut Far, _Microphone, Call) = Watching(&Fixture, &Session).await;
        let Ask = json!({"toolCall":{"functionCalls":[{"id":"a","name":"Look","args":{}}]}});
        Far.send(Ask.to_string().into()).await.unwrap();
        let Message = Far.next().await.unwrap().unwrap();
        let mut Answer: Value = serde_json::from_str(Message.to_text().unwrap()).unwrap();
        let Answer = Answer["toolResponse"]["functionResponses"][0].take();
        assert_eq!(Answer["response"]["Shown"] == true, Seen, "{Answer}");
        assert_eq!(Answer["parts"].is_array(), Seen);
        assert_eq!(Received(&Desk).len(), usize::from(Seen));
        Call.abort();
        Fixture.Stop().await;
    }
}
