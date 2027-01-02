//! What a speech model may ask of the Session: to have its Recipe do
//! something, to stop it, and to stay silent.
use super::*;
use crate::{CapabilityRouting::ScreenFrames::Glance, Voice::Work::Taken};
use std::collections::HashSet;

/// Characters of a finished Run's answer the speech model is told.
const Reported: usize = 4000;
/// How long one request may watch the screen.
const Longest: std::time::Duration = std::time::Duration::from_secs(600);
const Rules: &str = "You are the voice of an assistant that can also act. You cannot act yourself: whenever the user wants something done, looked up, opened, operated on a screen, or asks about what is on a screen you cannot see, call Work with the complete request in the user's language. Say briefly that you are on it; the result arrives later as a message, and you then tell the user in your own words. While work is underway, pass corrections and additions on with Work as well, and call Stop when the user wants it to end. Never claim something is done before its result arrives. The microphone stays open. Before you answer, decide who is being spoken to. Words to another person, such as a family member, a colleague or someone on the phone, are not for you, even when you are the only one who hears them. Then your only response is a call of Ignore: no words, no comment, no repetition.";

/// Added when the connection shares the screens the Recipe looks at.
const Pictures: &str = " You can see the computer screen the assistant works on: Look brings a picture of it, and after that a new one comes when the user speaks and the screen has changed. For every question about what that screen shows, call Look and answer from the picture it brings, without Work; earlier pictures are out of date. Never say that you cannot see the screen before Look has failed. Call Look with WatchSeconds when the user wants you to follow what they do there. Call Work when Look fails, for a phone, and for anything to be done or waited for.";

/// What the connection knows of the work it handed over.
#[derive(Default)]
pub(super) struct Watched {
    /// The Runs whose end somebody is already waiting to report.
    Runs: std::sync::Mutex<HashSet<String>>,
    /// Times the speech model stopped the work. It hears of that in the answer
    /// to its call, so work cancelled by it is not reported again.
    Stops: std::sync::atomic::AtomicU64,
    /// Asks for the screen, when the connection shares it.
    Glances: Option<mpsc::Sender<Glance>>,
}

impl Watched {
    pub(super) fn New(Glances: Option<mpsc::Sender<Glance>>) -> Self {
        Self {
            Glances,
            ..Self::default()
        }
    }
    /// Puts a fresh picture into the conversation and watches for a while.
    async fn Look(&self, Arguments: &Value) -> Result<Value> {
        let Invalid = || Fault::New("Tool.InvalidArguments", "WatchSeconds goes from 0 to 600");
        let Seconds = match &Arguments["WatchSeconds"] {
            Value::Null => 0.0,
            Given => Given.as_f64().ok_or_else(Invalid)?,
        };
        let Watch = std::time::Duration::try_from_secs_f64(Seconds)
            .ok()
            .filter(|Watch| *Watch <= Longest)
            .ok_or_else(Invalid)?;
        let Closed = || Fault::New("Voice.Link", "The screen is not shared with this call");
        let (Answer, Shown) = tokio::sync::oneshot::channel();
        let Glances = self.Glances.as_ref().ok_or_else(Closed)?;
        let Asked = Glances.send(Glance::Asked { Watch, Answer }).await;
        Asked.map_err(|_| Closed())?;
        Shown.await.map_err(|_| Closed())??;
        Ok(json!({"Shown":true,"WatchSeconds":Seconds}))
    }
    fn Stops(&self) -> u64 {
        self.Stops.load(std::sync::atomic::Ordering::SeqCst)
    }
}

pub(super) fn Instructions(Own: Option<&str>, Sees: bool) -> String {
    let Own = Own.map_or(String::new(), |Own| format!("\n\n{Own}"));
    let Sight = if Sees { Pictures } else { "" };
    format!("{Rules}{Sight}{Own}").chars().take(4000).collect()
}

pub(super) fn Tools(Sees: bool) -> Value {
    let Nothing = json!({"type":"object","properties":{}});
    let mut Tools = json!([
        {"Name":"Work","Description":"Hands a request, a correction or an addition to the assistant that can see and operate screens, use its tools and files. Returns at once; the result arrives later as a message.",
         "InputSchema":{"type":"object","properties":{"Task":{"type":"string","description":"The complete request, with everything the user said that matters to it."}},"required":["Task"]}},
        {"Name":"Stop","Description":"Stops the work underway at once.","InputSchema":Nothing},
        {"Name":"Ignore","Description":"Call this instead of answering when the speech was meant for someone else or for nobody.","InputSchema":Nothing}
    ]);
    if Sees && let Some(Tools) = Tools.as_array_mut() {
        Tools.push(json!({"Name":"Look","Description":"Puts a fresh picture of the computer screen the assistant works on into this conversation, before its answer, in which small text can be read.",
            "InputSchema":{"type":"object","properties":{"WatchSeconds":{"type":"number","minimum":0,"maximum":600,
                "description":"Go on receiving a picture whenever the screen changes, for this many seconds. Leave it out for a single look; 0 ends watching."}}}}));
    }
    Tools
}

/// What the speech model hears about a Run that ended.
fn Ending(State: &RunState, Said: &str) -> String {
    let Said: String = Said.trim().chars().take(Reported).collect();
    let How = match State {
        RunState::Completed => "The work is finished.",
        RunState::Cancelled => "The work was stopped.",
        _ => "The work did not finish.",
    };
    if Said.is_empty() {
        format!("{How} Tell the user.")
    } else {
        format!("{How} Tell the user the essence of this report:\n{Said}")
    }
}

impl Connection {
    /// Answers one call of the speech model.
    pub(super) async fn Called(
        self: &Arc<Self>,
        Back: &mpsc::WeakSender<Inbound>,
        Watched: &Arc<Watched>,
        Id: String,
        Name: String,
        Arguments: Value,
    ) {
        let Done = match Name.as_str() {
            "Ignore" => Ok(json!({"Silent":true})),
            "Stop" => {
                Watched
                    .Stops
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.StopWork().await.map(|Any| json!({"Stopped":Any}))
            }
            "Look" => Watched.Look(&Arguments).await,
            "Work" => self.Delegate(Back, Watched, &Id, &Arguments).await,
            _ => Err(Fault::New("Tool.Unknown", "Unknown function")),
        };
        let Output = match Done {
            Ok(Output) => Output,
            Err(Error) => json!({"Error":Error.Code,"Message":Error.Message}),
        };
        let Quiet = Name == "Ignore";
        if let Some(Back) = Back.upgrade()
            && Back
                .send(Inbound::Returned {
                    Id,
                    Name,
                    Output,
                    Quiet,
                })
                .await
                .is_err()
        {
            eprintln!("Realtime voice session ended before its answer");
        }
    }

    async fn Delegate(
        self: &Arc<Self>,
        Back: &mpsc::WeakSender<Inbound>,
        Watched: &Arc<Watched>,
        Id: &str,
        Arguments: &Value,
    ) -> Result<Value> {
        let Task = Words(&Arguments["Task"]).trim();
        if Task.is_empty() {
            return Err(Fault::New("Tool.InvalidArguments", "Task is empty"));
        }
        // Following begins before the request, so none of its steps is missed.
        let (Ready, Begun) = tokio::sync::oneshot::channel();
        let (Connection, Back, Watched) = (self.clone(), Back.clone(), Watched.clone());
        let Key = format!(
            "voice-{}-work-{}",
            self.Name,
            StableJson::Digest(&json!(Id))
        );
        let Task = Task.to_owned();
        self.Host.Tasks.spawn(async move {
            let Shutdown = Connection.Host.Shutdown.clone();
            tokio::select! {
                () = Shutdown.cancelled() => {}
                // Nobody is left to tell once the call is over.
                () = Closed(&Back) => {}
                () = Connection.Watch(&Back, &Watched, Key, Task, Ready) => {}
            }
        });
        let Joined = Begun
            .await
            .map_err(|_| Fault::New("Voice.Link", "The voice connection closed"))??;
        Ok(json!({"Accepted":true,"AddedToWorkUnderway":Joined}))
    }

    /// Gives the Recipe the request and tells the speech model how it ends.
    async fn Watch(
        &self,
        Back: &mpsc::WeakSender<Inbound>,
        Watched: &Watched,
        Key: String,
        Task: String,
        Ready: tokio::sync::oneshot::Sender<Result<bool>>,
    ) {
        let Stops = Watched.Stops();
        let Begun = async {
            let mut Following = self.Follow().await?;
            let Taken = self.Ask(&Key, Task).await?;
            let Joined = matches!(Taken, Taken::Input(_));
            Following.Of(Taken);
            Ok((Following, Joined))
        };
        let mut Following = match Begun.await {
            Ok((Following, Joined)) => {
                if Ready.send(Ok(Joined)).is_err() {
                    return;
                }
                Following
            }
            Err(Error) => {
                if Ready.send(Err(Error)).is_err() {
                    eprintln!("Voice work was refused after its call ended");
                }
                return;
            }
        };
        let mut Said = String::new();
        loop {
            let Report = match Following.Next().await {
                Ok(Step::Started(Run)) => {
                    // A correction joins a Run that is already being watched.
                    if Watched.Runs.lock().is_ok_and(|mut Runs| !Runs.insert(Run)) {
                        return;
                    }
                    continue;
                }
                Ok(Step::Said(Text)) => {
                    Said.push_str(&Text);
                    continue;
                }
                Ok(Step::Acted) => {
                    Said.clear();
                    continue;
                }
                Ok(Step::Asked) => {
                    "The work waits for the user to approve a step in the conversation window. Tell the user."
                        .into()
                }
                Ok(Step::Ended(State)) => {
                    if State == RunState::Cancelled && Watched.Stops() != Stops {
                        return;
                    }
                    Say(Back, Ending(&State, &Said)).await;
                    return;
                }
                Err(Error) => {
                    eprintln!("Following voice work: {}", Error.Code);
                    return;
                }
            };
            Say(Back, Report).await;
        }
    }
}

async fn Say(Back: &mpsc::WeakSender<Inbound>, Text: String) {
    if let Some(Back) = Back.upgrade()
        && Back.send(Inbound::Told(Text)).await.is_err()
    {
        eprintln!("Realtime voice session ended before a report");
    }
}

/// Returns once the voice call is over.
async fn Closed(Back: &mpsc::WeakSender<Inbound>) {
    while Back.upgrade().is_some_and(|Back| !Back.is_closed()) {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}
