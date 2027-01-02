use super::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::WebSocketStream;

fn Tools() -> Vec<RealtimeTool> {
    vec![RealtimeTool {
        Name: "Work".into(),
        Description: "Hand over work".into(),
        InputSchema: json!({"type":"object","properties":{"Task":{"type":"string"}},"required":["Task"]}),
    }]
}

#[test]
fn EachProviderDeclaresAndAnswersCallsItsOwnWay() {
    let OpenAi = Declared(Provider::OpenAi, &Tools());
    assert_eq!(OpenAi[0]["type"], "function");
    assert_eq!(OpenAi[0]["parameters"]["type"], "object");
    let Gemini = Declared(Provider::Gemini, &Tools());
    let Function = &Gemini[0]["functionDeclarations"][0];
    assert_eq!(Function["name"], "Work");
    assert_eq!(Function["parameters"]["type"], "OBJECT");
    assert_eq!(
        Function["parameters"]["properties"]["Task"]["type"],
        "STRING"
    );
    assert_eq!(Function["parameters"]["required"][0], "Task");

    let Output = json!({"Accepted":true});
    let OpenAi = Answer(Provider::OpenAi, "one", "Work", &Output);
    assert_eq!(OpenAi["item"]["call_id"], "one");
    assert_eq!(OpenAi["item"]["output"], "{\"Accepted\":true}");
    let Gemini = Answer(Provider::Gemini, "one", "Work", &Output);
    assert_eq!(
        Gemini["toolResponse"]["functionResponses"][0]["response"],
        Output
    );
}

#[test]
fn CallsAreReadFromFinishedRepliesOnly() {
    let Call = |Status: &str, Arguments: &str| {
        json!({"response":{"output":[
        {"type":"message","status":"completed"},
        {"type":"function_call","status":Status,"name":"Work","call_id":"one","arguments":Arguments}]}})
    };
    let Read = |Status, Arguments| Requested(Provider::OpenAi, &Call(Status, Arguments));
    let Found = Read("completed", "{\"Task\":\"Look\"}");
    assert_eq!(Found.len(), 1);
    assert_eq!(Found[0].Arguments["Task"], "Look");
    assert!(Read("incomplete", "{\"Task\"").is_empty());
    assert_eq!(Read("completed", "{").remove(0).Arguments, Value::Null);
    let Gemini = Requested(
        Provider::Gemini,
        &json!({"toolCall":{"functionCalls":[{"id":"two","name":"Stop","args":{}}]}}),
    );
    assert_eq!((Gemini[0].Id.as_str(), &*Gemini[0].Name), ("two", "Stop"));
}

/// A session and the far end of its socket.
async fn Connected(
    Provider: Provider,
    Outbound: &mpsc::Sender<Outbound>,
) -> (Session<'_>, WebSocketStream<TcpStream>) {
    let Listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Address = format!("ws://{}", Listener.local_addr().unwrap());
    let (Near, Far) = tokio::join!(tokio_tungstenite::connect_async(Address), async {
        let (Stream, _) = Listener.accept().await.unwrap();
        tokio_tungstenite::accept_async(Stream).await.unwrap()
    });
    let Session = Session {
        Provider,
        Socket: Near.unwrap().0,
        Outbound,
        Turns: VecDeque::new(),
        Next: 0,
        Usage: Value::Null,
        Pending: Value::Null,
        Ended: 0,
        InputBytes: 0,
        LastImage: None,
        Asked: None,
        OutputBytes: 0,
        Calls: 0,
        Speak: false,
        Responding: false,
        Hearing: false,
        Waiting: vec![],
    };
    (Session, Far)
}

async fn Sent(Far: &mut WebSocketStream<TcpStream>) -> Value {
    let Message = tokio::time::timeout(Duration::from_secs(5), Far.next())
        .await
        .expect("a message")
        .unwrap()
        .unwrap();
    serde_json::from_str(Message.to_text().unwrap()).unwrap()
}

async fn Hear(Session: &mut Session<'_>, Message: Value) {
    for Event in Read(Session.Provider, &Message.to_string()).unwrap() {
        Session.Handle(Event).await.unwrap();
    }
}

fn Work(Status: &str) -> Value {
    json!({"type":"response.done","response":{"output":[
        {"type":"function_call","status":Status,"name":"Work","call_id":"one","arguments":"{}"}]}})
}

fn Returned(Quiet: bool) -> Inbound {
    Inbound::Returned {
        Id: "one".into(),
        Name: "Work".into(),
        Output: json!({}),
        Quiet,
    }
}

#[tokio::test]
async fn AReplyGoesOnAfterItsCallAndStaysOneTurn() {
    let (Tell, mut Told) = mpsc::channel(64);
    let (mut Session, mut Far) = Connected(Provider::OpenAi, &Tell).await;
    Hear(&mut Session, json!({"type":"conversation.item.input_audio_transcription.completed","transcript":"Open it"})).await;
    Hear(&mut Session, json!({"type":"response.created"})).await;
    Hear(&mut Session, Work("completed")).await;
    // Something to say waits until the reply is over.
    Session
        .Listen(Inbound::Told("Finished".into()))
        .await
        .unwrap();
    Session.Listen(Returned(false)).await.unwrap();
    assert_eq!(Sent(&mut Far).await["item"]["type"], "function_call_output");
    assert_eq!(Sent(&mut Far).await["type"], "response.create");
    Hear(
        &mut Session,
        json!({"type":"response.output_audio_transcript.delta","delta":"Opening"}),
    )
    .await;
    Hear(
        &mut Session,
        json!({"type":"response.done","response":{"output":[]}}),
    )
    .await;
    let Announced = Sent(&mut Far).await;
    assert_eq!(Announced["item"]["content"][0]["text"], "Finished");
    assert_eq!(Sent(&mut Far).await["type"], "response.create");
    Hear(
        &mut Session,
        json!({"type":"response.output_audio_transcript.delta","delta":"It is done"}),
    )
    .await;
    Hear(
        &mut Session,
        json!({"type":"response.done","response":{"output":[]}}),
    )
    .await;
    let mut Ended = vec![];
    let mut Calls = 0;
    while let Ok(Event) = Told.try_recv() {
        match Event {
            Outbound::TurnEnded {
                User, Assistant, ..
            } => Ended.push((User, Assistant)),
            Outbound::Called { .. } => Calls += 1,
            _ => {}
        }
    }
    assert_eq!(Calls, 1);
    assert_eq!(
        Ended,
        [
            ("Open it".into(), "Opening".into()),
            (String::new(), "It is done".into())
        ]
    );
}

#[tokio::test]
async fn AQuietAnswerEndsTheTurnWithoutAReply() {
    let (Tell, mut Told) = mpsc::channel(64);
    let (mut Session, mut Far) = Connected(Provider::OpenAi, &Tell).await;
    Hear(&mut Session, json!({"type":"conversation.item.input_audio_transcription.completed","transcript":"Dinner is ready"})).await;
    Hear(&mut Session, Work("completed")).await;
    Session.Listen(Returned(true)).await.unwrap();
    assert_eq!(Sent(&mut Far).await["item"]["type"], "function_call_output");
    // The next message is the announcement, not a requested reply.
    Session.Listen(Inbound::Told("Later".into())).await.unwrap();
    assert_eq!(Sent(&mut Far).await["item"]["role"], "system");
    let Ended = std::iter::from_fn(|| Told.try_recv().ok())
        .filter(|Event| matches!(Event, Outbound::TurnEnded { .. }))
        .count();
    assert_eq!(Ended, 1);
}

#[tokio::test]
async fn GeminiIsAnsweredAndToldInItsOwnMessages() {
    let (Tell, _Told) = mpsc::channel(64);
    let (mut Session, mut Far) = Connected(Provider::Gemini, &Tell).await;
    Hear(
        &mut Session,
        json!({"toolCall":{"functionCalls":[{"id":"one","name":"Work","args":{}}]}}),
    )
    .await;
    Session.Listen(Returned(false)).await.unwrap();
    assert!(Sent(&mut Far).await["toolResponse"].is_object());
    Hear(
        &mut Session,
        json!({"serverContent":{"outputTranscription":{"text":"On it"}}}),
    )
    .await;
    Session.Listen(Inbound::Told("Done".into())).await.unwrap();
    Hear(&mut Session, json!({"serverContent":{"turnComplete":true}})).await;
    assert_eq!(Sent(&mut Far).await["realtimeInput"]["text"], "Done");
}

#[tokio::test]
async fn AScreenGeminiAskedForComesWithTheAnswerHoweverSoonItFollows() {
    let (Tell, _Told) = mpsc::channel(64);
    let (mut Session, mut Far) = Connected(Provider::Gemini, &Tell).await;
    let Seen = |Jpeg: &str, Close| {
        Inbound::Image(Viewport {
            Jpeg: Jpeg.into(),
            Close,
            Until: Instant::now() + Duration::from_secs(5),
        })
    };
    let Answered = |Output| Inbound::Returned {
        Id: "one".into(),
        Name: "Look".into(),
        Output,
        Quiet: false,
    };
    let mut Raw = Vec::new();
    image::codecs::jpeg::JpegEncoder::new(&mut Raw)
        .encode_image(&image::RgbImage::new(64, 32))
        .unwrap();
    let Asked = STANDARD.encode(Raw);
    // The user speaks, and the model looks again within the second that
    // separates two frames of the video stream.
    Session.Listen(Seen("spoken", false)).await.unwrap();
    Session.Listen(Seen("too soon", false)).await.unwrap();
    Session.Listen(Seen(&Asked, true)).await.unwrap();
    let Output = json!({"Shown":true});
    Session.Listen(Answered(Output.clone())).await.unwrap();
    Session.Listen(Answered(Output)).await.unwrap();
    let Spoken = Sent(&mut Far).await;
    assert_eq!(Spoken["realtimeInput"]["video"]["data"], "spoken");
    let Message = Sent(&mut Far).await;
    let Answer = &Message["toolResponse"]["functionResponses"][0];
    assert_eq!(Answer["id"], "one");
    let Taken = Answer["response"]["Taken"].as_str().unwrap();
    assert!(chrono::NaiveDateTime::parse_from_str(Taken, "%d %B %Y, %H:%M:%S").is_ok());
    let Parts = Answer["parts"].as_array().unwrap();
    assert_eq!(Parts[0]["inlineData"]["data"], Asked);
    for (Name, Part) in ["Screen", "TopLeft", "TopRight", "BottomLeft", "BottomRight"]
        .iter()
        .zip(Parts)
    {
        let File = &Part["inlineData"]["displayName"];
        assert_eq!(*File, Answer["response"][Name]["$ref"]);
    }
    assert_eq!(Parts.len(), 5);
    // A picture answers one call.
    let Later = Sent(&mut Far).await;
    assert!(
        Later["toolResponse"]["functionResponses"][0]
            .get("parts")
            .is_none()
    );
}
