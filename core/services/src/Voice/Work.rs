//! What is said to a Session that may already be at work: a Run is started or
//! corrected, followed to its end, or stopped.
use super::*;
use std::collections::VecDeque;

/// Binary answers at or above this probability count as yes.
const Likely: f64 = 0.5;

/// What one utterance asks for.
pub(super) enum Meaning {
    Work,
    Stop,
    /// It was said to someone else.
    Nothing,
}

/// Where an utterance went.
pub(super) enum Taken {
    Run(String),
    /// Queued for the Run underway, which reads it after its current step.
    Input(String),
}

/// What happens in a followed Run.
#[derive(Debug)]
pub(super) enum Step {
    Started(String),
    Said(String),
    /// It called a tool; what it said before was not its answer yet.
    Acted,
    /// It waits for a person's approval.
    Asked,
    Ended(RunState),
}

/// Reads a Session's events from one moment on and keeps those of one Run.
pub(super) struct Following<'a> {
    Connection: &'a Connection,
    Changed: ArmillaryStore::Subscription,
    After: u64,
    Page: VecDeque<Event>,
    Input: Option<String>,
    /// Whether the Run is known and its start not told yet.
    Started: bool,
    pub Run: Option<String>,
}

impl Following<'_> {
    pub fn Of(&mut self, Taken: Taken) {
        match Taken {
            Taken::Run(Run) => {
                self.Started = true;
                self.Run = Some(Run);
            }
            Taken::Input(Input) => self.Input = Some(Input),
        }
    }

    /// The next step of the Run. A withdrawn input ends as cancelled.
    pub async fn Next(&mut self) -> Result<Step> {
        if std::mem::take(&mut self.Started)
            && let Some(Run) = &self.Run
        {
            return Ok(Step::Started(Run.clone()));
        }
        loop {
            while let Some(Event) = self.Page.pop_front() {
                if let Some(Step) = self.Step(Event)? {
                    return Ok(Step);
                }
            }
            let Host = &self.Connection.Host;
            self.Page = Host
                .Events(
                    &self.Connection.Caller,
                    &self.Connection.Session,
                    self.After,
                    LimitEventPage as u32,
                )
                .await?
                .into();
            if self.Page.is_empty() {
                self.Changed.Changed().await;
            }
        }
    }

    fn Step(&mut self, Event: Event) -> Result<Option<Step>> {
        self.After = Event
            .Sequence
            .parse()
            .map_err(|_| Fault::New("Event.Sequence", "Invalid event sequence"))?;
        if self.Input.is_some()
            && Event.Type == "Extension.Input.State"
            && Event.Payload["InputId"].as_str() == self.Input.as_deref()
        {
            self.Input = None;
            self.Run = Event.RunId.clone();
            return Ok(Some(match &self.Run {
                Some(Run) => Step::Started(Run.clone()),
                None => Step::Ended(RunState::Cancelled),
            }));
        }
        if self.Run.is_none() || Event.RunId != self.Run {
            return Ok(None);
        }
        Ok(match Event.Type.as_str() {
            "Model.Text" => Some(Step::Said(Words(&Event.Payload["Text"]).to_owned())),
            "Tool.Intent" => Some(Step::Acted),
            "Run.State" => match serde_json::from_value(Event.Payload["State"].clone()) {
                Ok(RunState::AwaitingPermission) => Some(Step::Asked),
                Ok(RunState::Queued | RunState::Running) => None,
                Ok(State) => Some(Step::Ended(State)),
                Err(_) => return Err(Fault::New("Event.Invalid", "Unknown Run state")),
            },
            _ => None,
        })
    }
}

fn Question(Name: &str, Question: &str) -> Value {
    json!({"Name":Name,"Kind":"Binary","Question":Question})
}

/// Whether the judgement holds. A question the model declined does not.
fn Holds(Answers: &Value, Name: &str) -> Option<bool> {
    Answers["Answers"]
        .as_array()?
        .iter()
        .find(|Answer| Answer["Name"] == Name)?["Probability"]
        .as_f64()
        .map(|Probability| Probability >= Likely)
}

impl Connection {
    /// Starts following the Session's events from this moment.
    pub(super) async fn Follow(&self) -> Result<Following<'_>> {
        let Changed = self.Host.EventsChanged(&self.Caller, &self.Session).await?;
        let View = self.Host.Store.Session(&self.Session).await?;
        Ok(Following {
            Connection: self,
            Changed,
            After: View
                .Cursor
                .parse()
                .map_err(|_| Fault::New("Event.Sequence", "Invalid event sequence"))?,
            Page: VecDeque::new(),
            Input: None,
            Started: false,
            Run: None,
        })
    }

    /// Gives the Recipe something to do, or corrects what it is doing.
    pub(super) async fn Ask(&self, Key: &str, Text: String) -> Result<Taken> {
        let Started = self
            .Host
            .StartRun(
                &self.Caller,
                &self.Session,
                Key,
                RunRequest {
                    TimeZone: None,
                    Input: Text.clone(),
                    AttemptOf: None,
                    Driven: None,
                    Workflow: None,
                    Skill: None,
                    Compaction: None,
                    Controls: None,
                    Attachments: None,
                    CompactionWindow: None,
                },
            )
            .await;
        match Started {
            Ok(Run) => Ok(Taken::Run(Run.Id)),
            Err(Error) if Error.Code == "Run.Active" => {
                let Input = self
                    .Host
                    .EnqueueInput(
                        &self.Caller,
                        &self.Session,
                        Key,
                        SessionInputRequest {
                            Input: Text,
                            Priority: InputPriority::Next,
                            Skill: None,
                            Attachments: None,
                            CompactionWindow: None,
                            WhenOnline: None,
                            TimeZone: None,
                        },
                    )
                    .await?;
                if let Ok(mut Queued) = self.Queued.lock() {
                    Queued.push(Input.Id.clone());
                }
                Ok(Taken::Input(Input.Id))
            }
            Err(Error) => Err(Error),
        }
    }

    /// Stops the Runs at work and takes back what this connection queued for
    /// them. Returns whether anything was at work.
    pub(super) async fn StopWork(&self) -> Result<bool> {
        let Queued = self
            .Queued
            .lock()
            .map(|mut Queued| std::mem::take(&mut *Queued))
            .map_err(|_| Fault::New("Voice.Link", "The voice connection failed"))?;
        for Input in Queued {
            match self
                .Host
                .WithdrawInput(&self.Caller, &self.Session, &Input)
                .await
            {
                Err(Error) if Error.Code != "Input.ConsumedConflict" => return Err(Error),
                _ => {}
            }
        }
        let Working = self.Host.Sessions.Working(&self.Session).await;
        for Run in &Working {
            self.Host.Cancel(&self.Caller, Run).await?;
        }
        Ok(!Working.is_empty())
    }

    /// Judges an utterance before it reaches the Recipe.
    pub(super) async fn Meant(
        &self,
        Decide: &ResolvedCapability,
        Turn: u64,
        Text: &str,
        Cancel: &CancellationToken,
    ) -> Result<Meaning> {
        let Working = self.Host.Sessions.Busy(&self.Session).await;
        let mut Questions = vec![Question(
            "Addressed",
            "Was this said to the assistant, as a request, question, correction or reply, rather than to another person in the room, by a television or as talk to oneself?",
        )];
        if Working {
            Questions.push(Question(
                "Stop",
                "Does the speaker want the assistant to stop the work it is doing now and do nothing else?",
            ));
        }
        let State = format!(
            "A microphone stays open beside a voice assistant{}. It heard: \"{}\"",
            if Working {
                " that is carrying out a task right now"
            } else {
                ""
            },
            Text.chars().take(4000).collect::<String>()
        );
        let Judged = self
            .Call(
                Decide,
                &format!("{Turn}:Decide"),
                &json!({"State":State,"Questions":Questions}),
                Cancel,
            )
            .await?;
        // What the judge cannot tell is taken as said to the assistant.
        Ok(if Holds(&Judged.Data, "Addressed") == Some(false) {
            Meaning::Nothing
        } else if Holds(&Judged.Data, "Stop") == Some(true) {
            Meaning::Stop
        } else {
            Meaning::Work
        })
    }
}
