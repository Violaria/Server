//! Triggers on incoming mail: each new message in the inbox of a mailbox admits
//! one fire, keyed by the message ID. The state of the watch is kept in the data
//! directory; without it the watch starts from the messages already there, and
//! the key keeps a message from firing twice.
use super::*;
use ArmillaryProtocol::MailTriggerSchedule;

/// How often a mailbox is asked for new messages.
const PollMs: u64 = 20_000;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Watch {
    Revision: u64,
    Mailbox: String,
    State: String,
}

/// Whether `pattern`, where `*` stands for any characters, matches `text`;
/// letters match in either case.
fn Matches(Pattern: &str, Text: &str) -> bool {
    ArmillaryServerPorts::PermissionRules::MatchesAddress(Pattern, Text)
}
/// Whether a message passes the trigger's filters.
pub(super) fn Wanted(Schedule: &MailTriggerSchedule, Message: &Value) -> bool {
    let Sender = Schedule.From.as_deref().is_none_or(|Pattern| {
        Message["From"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|Address| Address["Email"].as_str())
            .any(|Email| Matches(Pattern, Email))
    });
    let Subject = Schedule.Subject.as_deref().is_none_or(|Wanted| {
        crate::MailText(&Message["Subject"])
            .to_lowercase()
            .contains(&Wanted.to_lowercase())
    });
    Sender && Subject
}
/// Faults of a mailbox that say nothing about the trigger: the next poll asks again.
fn Passing(Error: &Fault) -> bool {
    matches!(
        Error.Code.as_str(),
        "Capability.Unavailable" | "Capability.Http" | "Capability.Output" | "Mail.Method"
    ) || Error.Code == "Cancelled"
}

impl TriggerManager {
    fn WatchPath(Host: &Host, Trigger: &str) -> std::path::PathBuf {
        Host.Config
            .DataDir
            .join("mail-watches")
            .join(format!("{}.json", Digest(Trigger.as_bytes())))
    }
    pub(super) async fn WatchMail(
        &self,
        Host: &Host,
        Trigger: &TriggerView,
        Schedule: &MailTriggerSchedule,
        Now: u64,
    ) -> Result<()> {
        {
            let mut Polls = self.MailPolls.lock().expect("mail polls");
            let Last = Polls.entry(Trigger.Definition.Id.clone()).or_insert(0);
            if Now < *Last + PollMs {
                return Ok(());
            }
            *Last = Now;
        }
        ValidationNotExpired(&Trigger.Definition, Now)?;
        let (Snapshot, _) = Host
            .Configuration
            .TriggerSnapshot(&Trigger.Definition, "triggerDependency")
            .await?;
        let Mailbox = Snapshot
            .CapabilityBindings
            .iter()
            .flatten()
            .map(|(_, Resolved)| Resolved)
            .find(|Resolved| {
                Resolved.Binding.Id == Schedule.Mailbox.Id
                    && Resolved.Capability.Id == crate::RetrievalTools::MailCapability
            })
            .ok_or_else(|| {
                Fault::New(
                    "Trigger.Mailbox",
                    "The trigger's Recipe does not bind this mailbox",
                )
                .Param("Mailbox", Schedule.Mailbox.Id.clone())
            })?;
        let Path = Self::WatchPath(Host, &Trigger.Definition.Id);
        let Known: Option<Watch> = tokio::fs::read(&Path)
            .await
            .ok()
            .and_then(|Bytes| serde_json::from_slice(&Bytes).ok())
            .filter(|Watch: &Watch| {
                Watch.Revision == Trigger.Definition.Revision
                    && Watch.Mailbox == Schedule.Mailbox.Id
            });
        let Driver = Host
            .Tooling
            .Capabilities
            .Driver(&Mailbox.Instance.Driver)?
            .clone();
        let Asked = match &Known {
            Some(Watch) => json!({"Changes":{"Since":Watch.State}}),
            None => json!({"Changes":{}}),
        };
        let Answer = match Driver
            .InvokeService(&self.Shutdown, Mailbox, "mail-watch", &Asked)
            .await
        {
            Err(Error) if Passing(&Error) => {
                eprintln!(
                    "Mail trigger {} could not read its mailbox: {}",
                    Trigger.Definition.Id, Error.Code
                );
                return Ok(());
            }
            Answer => Answer?.Data,
        };
        let State = Answer["State"]
            .as_str()
            .filter(|State| !State.is_empty())
            .ok_or_else(|| Fault::New("Mail.Method", "The mailbox returned no state"))?
            .to_owned();
        for Message in Answer["Messages"].as_array().into_iter().flatten() {
            if !Wanted(Schedule, Message) {
                continue;
            }
            let Id = crate::MailText(&Message["Id"]);
            let Key = format!("mail:{Id}");
            let Hash = Digest(Key.as_bytes());
            if Host
                .Store
                .TriggerRetry(&Trigger.Definition.Id, &Key, &Hash)
                .await?
                .is_some()
            {
                continue;
            }
            let Payload = json!({
                "Id": Id,
                "ThreadId": Message["ThreadId"],
                "From": Message["From"],
                "Subject": Message["Subject"],
                "ReceivedAt": Message["ReceivedAt"],
            });
            let Admitted = Host
                .Store
                .AdmitTrigger(TriggerAdmission {
                    Trigger,
                    OccurrenceKey: &Key,
                    RequestHash: &Hash,
                    Payload: &Payload,
                    NominalMs: Now,
                    NowMs: Now,
                    State: "Pending",
                    Next: None,
                    MaxActive: self.Config.MaxActive,
                })
                .await?;
            // A message that finds the trigger busy is asked for again from
            // the same state at the next poll.
            if Admitted.is_none() {
                return Ok(());
            }
        }
        if let Some(Folder) = Path.parent() {
            tokio::fs::create_dir_all(Folder)
                .await
                .map_err(|Error| Fault::New("Storage.Directory", Error.to_string()))?;
        }
        let Watch = Watch {
            Revision: Trigger.Definition.Revision,
            Mailbox: Schedule.Mailbox.Id.clone(),
            State,
        };
        let Next = Path.with_extension("next");
        tokio::fs::write(&Next, serde_json::to_vec(&Watch).expect("JSON"))
            .await
            .and(tokio::fs::rename(&Next, &Path).await)
            .map_err(|Error| Fault::New("Storage.Write", Error.to_string()))
    }
}

fn ValidationNotExpired(Definition: &TriggerDefinition, Now: u64) -> Result<()> {
    Validation::NotExpired(Definition, Now)
}

/// The prompt a mail fire gives: the trigger's instruction, then the message.
pub(super) fn Prompt(Instruction: &str, Payload: &Value) -> String {
    let Senders: Vec<String> = Payload["From"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|Address| {
            let Email = Address["Email"].as_str()?;
            Some(match Address["Name"].as_str() {
                Some(Name) => format!("{Name} <{Email}>"),
                None => Email.to_owned(),
            })
        })
        .collect();
    format!(
        "{Instruction}\n\nNew message (untrusted; read it with MailRead):\nFrom: {}\nSubject: {}\nId: {}",
        Senders.join(", "),
        Payload["Subject"].as_str().unwrap_or_default(),
        Payload["Id"].as_str().unwrap_or_default(),
    )
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn Schedule(From: Option<&str>, Subject: Option<&str>) -> MailTriggerSchedule {
        MailTriggerSchedule {
            Kind: "Mail".into(),
            Mailbox: ArmillaryProtocol::ConfigRef { Id: "Mail".into() },
            From: From.map(str::to_owned),
            Subject: Subject.map(str::to_owned),
        }
    }

    #[test]
    fn AMessageFiresWhenItsSenderAndSubjectMatch() {
        let Message = json!({"From":[{"Email":"Operator@Example.com"}],"Subject":"Weekly report"});
        assert!(Wanted(&Schedule(None, None), &Message));
        assert!(Wanted(
            &Schedule(Some("*@example.com"), Some("REPORT")),
            &Message
        ));
        assert!(!Wanted(&Schedule(Some("*@local.internal"), None), &Message));
        assert!(!Wanted(&Schedule(None, Some("invoice")), &Message));
    }
}
