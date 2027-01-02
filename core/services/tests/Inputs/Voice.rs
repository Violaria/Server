//! A speech model hands work to the Session's Recipe.
use super::*;
use ArmillaryServerCore::{Caller, VoiceOutbound};
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

/// The provider's end of a realtime session.
struct Far(WebSocketStream<TcpStream>);

impl Far {
    async fn Say(&mut self, Value: Value) {
        self.0
            .send(Message::Text(Value.to_string().into()))
            .await
            .unwrap();
    }
    async fn Call(&mut self, Id: &str, Name: &str, Arguments: Value) {
        self.Say(json!({"type":"response.created"})).await;
        self.Say(json!({"type":"response.done","response":{"output":[
            {"type":"function_call","status":"completed","call_id":Id,"name":Name,"arguments":Arguments.to_string()}]}})).await;
    }
    /// What the Host sends next, past requests for a reply.
    async fn Next(&mut self) -> Value {
        loop {
            let Received = tokio::time::timeout(Duration::from_secs(20), self.0.next())
                .await
                .expect("the Host answers")
                .unwrap()
                .unwrap();
            let Value: Value = serde_json::from_str(Received.to_text().unwrap()).unwrap();
            if Value["type"] != "response.create" {
                return Value;
            }
            // The model replies to every request at once.
            self.Say(json!({"type":"response.done","response":{"output":[]}}))
                .await;
        }
    }
    async fn Answer(&mut self) -> Value {
        let Item = self.Next().await;
        assert_eq!(Item["item"]["type"], "function_call_output", "{Item}");
        serde_json::from_str(Item["item"]["output"].as_str().unwrap()).unwrap()
    }
    /// Reads reports until `Count` of them hold `Text`; several may arrive at
    /// once, and the answer to a call may come between them.
    async fn Told(&mut self, Text: &str, Count: usize) -> Vec<Value> {
        let (mut Found, mut Items) = (0, vec![]);
        while Found < Count {
            let Item = self.Next().await;
            Found += Item["item"]["content"].to_string().matches(Text).count();
            Items.push(Item);
        }
        assert_eq!(Found, Count);
        Items
    }
}

async fn Publish(Host: &Host, Kind: &str, Body: Value) {
    Host.PublishConfig(&Caller::LocalOwner, Kind, 0, Body)
        .await
        .unwrap();
}

#[tokio::test]
async fn ASpeechModelHandsOverCorrectsAndStopsWork() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Host = &Fixture.Host;
    Publish(Host, "Capabilities", json!({"Id":"Audio.Realtime","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"OutputSchema":{"type":"object"}})).await;
    Publish(Host, "Instances", json!({"Id":"speech","Revision":1,"Driver":"OpenAI","Endpoint":Endpoint,"ResourceGroup":"s","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await;
    Publish(Host, "CapabilityBindings", json!({"Id":"speech","Revision":1,"Instance":{"Id":"speech"},"Capability":{"Id":"Audio.Realtime"},"Model":"talker","TimeoutSeconds":60,"MaxOutputBytes":1048576,"Parameters":{}})).await;

    let Settings: ArmillaryProtocol::VoiceSettings = serde_json::from_value(
        json!({"Mode":"Provider","Realtime":{"Id":"speech","Revision":1},"Instructions":"Be brief","Delegate":true,"ScreenSpeed":"Default"}),
    )
    .unwrap();
    // Six of the ten minutes the owner allows are used.
    let Store = &Host.Store;
    let Allowed = json!({"ExpectedRevision":0,"WeekMinutes":10});
    Store
        .SetScreenTime(
            Caller::LocalOwner.Owner(),
            &serde_json::from_value(Allowed).unwrap(),
        )
        .await
        .unwrap();
    let Spend = async |Minutes: u64| {
        let Spent = Duration::from_secs(60 * Minutes);
        let Kind = ArmillaryStore::ScreenActivity::Listen;
        Store
            .ChargeScreenTime(Caller::LocalOwner.Owner(), &Session, Kind, Spent)
            .await
            .unwrap();
    };
    Spend(6).await;
    let Again = Settings.clone();
    let (Microphone, Heard) = tokio::sync::mpsc::channel(8);
    let (Outbound, mut Frames) = tokio::sync::mpsc::channel::<VoiceOutbound>(256);
    let Call = {
        let (Host, Session) = (Host.clone(), Session.clone());
        tokio::spawn(async move {
            Host.Voice(&Caller::LocalOwner, &Session, Settings, Heard, Outbound)
                .await
        })
    };
    let Drained = tokio::spawn(async move {
        let mut Notices = vec![];
        while let Some(Message) = Frames.recv().await {
            if let VoiceOutbound::Frame(Frame) = Message
                && let Some(Use) = Frame.Allowance
            {
                Notices.push(Use);
            }
        }
        Notices
    });
    let (Stream, _) = Listener.accept().await.unwrap();
    let mut Speech = Far(tokio_tungstenite::accept_async(Stream).await.unwrap());

    let Opened = Speech.Next().await;
    let Rules = Opened["session"]["instructions"].as_str().unwrap();
    assert!(Rules.ends_with("Be brief"));
    // It is told how to see the screen this connection shares with it.
    assert!(Rules.contains("call Look"));
    let Names: Vec<_> = Opened["session"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|Tool| Tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(Names, ["Work", "Stop", "Ignore", "Look"]);
    // This Host has no devices, so there is no screen to show.
    Speech.Call("z", "Look", json!({})).await;
    assert_eq!(Speech.Answer().await["Error"], "Voice.Link");

    // The Recipe does the work, and the model is told how it ended.
    Speech.Call("a", "Work", json!({"Task":"Look it up"})).await;
    assert_eq!(Speech.Answer().await["AddedToWorkUnderway"], false);
    let Report = Speech.Told("finished", 1).await.remove(0);
    assert!(
        Report["item"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with("Done")
    );

    // A correction reaches the Run underway, or the one right after it.
    Speech.Call("b", "Work", json!({"Task":"hold"})).await;
    assert_eq!(Speech.Answer().await["AddedToWorkUnderway"], false);
    Speech
        .Call("c", "Work", json!({"Task":"Blue instead"}))
        .await;
    assert_eq!(Speech.Answer().await["AddedToWorkUnderway"], true);
    Fixture.Backend.Gate.add_permits(1);
    Speech.Told("finished", 2).await;
    let Asked = Fixture.Backend.Requests.lock().await.len();
    assert_eq!(Asked, 3);

    // Stopping ends the Run and takes back what waited for it.
    Speech.Call("d", "Work", json!({"Task":"hold"})).await;
    assert_eq!(Speech.Answer().await["Accepted"], true);
    Speech.Call("e", "Work", json!({"Task":"More"})).await;
    assert_eq!(Speech.Answer().await["AddedToWorkUnderway"], true);
    Speech.Call("f", "Stop", json!({})).await;
    // The answer to the call tells of the stop, and no report repeats it.
    assert_eq!(Speech.Answer().await["Stopped"], true);
    assert!(
        Host.Inputs(&Caller::LocalOwner, &Session)
            .await
            .unwrap()
            .Pending
            .is_empty()
    );
    Speech.Call("g", "Work", json!({"Task":" "})).await;
    assert_eq!(Speech.Answer().await["Error"], "Tool.InvalidArguments");

    drop(Microphone);
    tokio::time::timeout(Duration::from_secs(10), Call)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    // The client heard of the allowance once.
    let Notices = Drained.await.unwrap();
    assert_eq!(Notices.len(), 1);
    assert!(Notices[0].UsedMs >= 6 * 60_000);
    Spend(4).await;
    let (_Microphone, Heard) = tokio::sync::mpsc::channel(8);
    let (Outbound, _Frames) = tokio::sync::mpsc::channel(8);
    let Refused = Host
        .Voice(&Caller::LocalOwner, &Session, Again, Heard, Outbound)
        .await;
    assert_eq!(Refused.unwrap_err().Code, "ScreenTime.Exhausted");
}
