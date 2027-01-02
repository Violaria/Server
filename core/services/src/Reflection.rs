//! Reflection after a Run: when a Run of a Recipe ends with an outcome its
//! memory policy names, the Host runs the policy's Recipe once on a digest of
//! that Run, so that what it teaches is kept in memory as lessons and the
//! entries it relied on are verified.
use crate::*;
use ArmillaryProtocol::{MemoryEntryState, MemoryReflectionSignal as Signal};

/// The first line of every reflection input; a Run that starts with it is a
/// reflection and is not reflected on.
const Header: &str = "# Reflection on Run ";
/// Bytes of the request, the reply and each tool argument the digest keeps.
const TextBytes: usize = 4096;
const ArgumentBytes: usize = 1024;
/// Lessons per failed tool the digest lists.
const LessonsPerTool: u64 = 5;

const Instructions: &str = "The Run below ended with the outcomes listed under Signals. Review it as yourself and keep in memory what it teaches.

- For a mistake that another action would have avoided, write a lesson with MemoryWrite: Kind Lesson, Tools naming the tools involved, and the text stating the situation, what to do and why. Search first; when a lesson on the same matter exists, replace it instead of adding a variant.
- For each entry under Entries, call MemoryVerify: Held true when this Run bore it out, false when it misled or proved wrong. Replace or forget an entry that is wrong.
- Write nothing for an outcome that teaches nothing beyond this Run, such as a passing network failure or a denial the user explained.

Finish with one line for each change you made, or a line saying there was nothing to keep.";

/// `Text` cut to at most `Bytes` bytes at a character boundary.
fn Cut(Text: &str, Bytes: usize) -> String {
    if Text.len() <= Bytes {
        return Text.into();
    }
    let mut End = Bytes;
    while !Text.is_char_boundary(End) {
        End -= 1;
    }
    format!("{}…", &Text[..End])
}

fn Name(Signal: &Signal) -> &'static str {
    match Signal {
        Signal::ToolFailed => "ToolFailed",
        Signal::ApprovalDenied => "ApprovalDenied",
        Signal::OutcomeUnknown => "OutcomeUnknown",
        Signal::Reconciled => "Reconciled",
        Signal::RunFailed => "RunFailed",
        Signal::RunInterrupted => "RunInterrupted",
        Signal::RunCompleted => "RunCompleted",
    }
}

impl ServerCore {
    /// After `Run` ends, starts its Recipe's reflection when the Run shows a
    /// signal the Recipe chose.
    pub(crate) fn ScheduleReflection(self: &Arc<Self>, Session: String, Run: String) {
        if self.Shutdown.is_cancelled() {
            return;
        }
        let Host = self.clone();
        tokio::spawn(async move {
            if let Err(Error) = Host.Reflect(&Session, &Run).await {
                eprintln!("Reflection on Run {Run} failed: {}", Error.Code);
            }
        });
    }

    async fn Reflect(self: &Arc<Self>, Session: &str, Run: &str) -> Result<()> {
        let View = self.Store.Run(Run).await?;
        if View.Compaction.is_some() || View.Workflow.is_some() || View.Driven == Some(true) {
            return Ok(());
        }
        let Ended = match View.State {
            RunState::Completed => Signal::RunCompleted,
            RunState::Failed => Signal::RunFailed,
            RunState::Interrupted => Signal::RunInterrupted,
            _ => return Ok(()),
        };
        let Snapshot = self.Store.RunSnapshot(Run).await?;
        let Some(Policy) = Snapshot
            .Recipe
            .SourceMemory
            .as_ref()
            .and_then(|Policy| Policy.Reflection.as_ref())
        else {
            return Ok(());
        };
        let Outcome = self.Store.RunOutcome(Session, Run).await?;
        if Outcome.Input.starts_with(Header) {
            return Ok(());
        }
        let Denied = |Call: &ArmillaryStore::CallOutcome| {
            Call.Error
                .as_ref()
                .is_some_and(|Error| Error["Code"] == "Permission.Denied")
        };
        let mut Shown = vec![Ended.clone()];
        if Outcome.Failed.iter().any(|Call| !Denied(Call)) {
            Shown.push(Signal::ToolFailed);
        }
        if Outcome.Failed.iter().any(Denied) {
            Shown.push(Signal::ApprovalDenied);
        }
        if !Outcome.Unknown.is_empty() {
            Shown.push(Signal::OutcomeUnknown);
        }
        if !Outcome.Reconciliations.is_empty() {
            Shown.push(Signal::Reconciled);
        }
        if !Shown.iter().any(|Shown| Policy.Signals.contains(Shown)) {
            return Ok(());
        }
        let mut Signals = vec![];
        for Call in &Outcome.Failed {
            Signals.push(json!({
                "Signal": if Denied(Call) { "ApprovalDenied" } else { "ToolFailed" },
                "Tool": Call.Name,
                "Arguments": Cut(&Call.Arguments.to_string(), ArgumentBytes),
                "Error": Call.Error,
            }));
        }
        for Call in &Outcome.Unknown {
            Signals.push(json!({
                "Signal": "OutcomeUnknown",
                "Tool": Call.Name,
                "Arguments": Cut(&Call.Arguments.to_string(), ArgumentBytes),
            }));
        }
        for Note in &Outcome.Reconciliations {
            Signals.push(json!({"Signal": "Reconciled", "Reconciliation": Note}));
        }
        if Ended != Signal::RunCompleted {
            Signals.push(json!({"Signal": Name(&Ended), "Error": View.Error}));
        }
        let Tools: Vec<String> = Outcome
            .Failed
            .iter()
            .chain(&Outcome.Unknown)
            .map(|Call| Call.Name.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let Entries = self.ReflectedEntries(&Snapshot, &Tools).await?;
        let Digest = json!({
            "Session": Session,
            "Request": Cut(&Outcome.Input, TextBytes),
            "Reply": Outcome.Reply.as_deref().map(|Reply| Cut(Reply, TextBytes)),
            "Signals": Signals,
            "Entries": Entries,
        });
        let Input = format!(
            "{Header}{Run}\n\n{Instructions}\n\n```json\n{}\n```",
            serde_json::to_string_pretty(&Digest)
                .map_err(|Error| Fault::New("Reflection.Digest", Error.to_string()))?
        );
        let Source = self.Store.Session(Session).await?;
        let Caller = self.Store.RunDispatchCaller(Run).await?;
        let Started = self
            .RunRecipe(
                &Caller,
                &Policy.Recipe,
                &format!("reflection:{Run}"),
                RecipeRunRequest {
                    WorkspaceId: Source.WorkspaceId.clone(),
                    Model: None,
                    Controls: None,
                    Worktree: None,
                    Run: RunRequest {
                        TimeZone: None,
                        Input,
                        Compaction: None,
                        CompactionWindow: None,
                        Controls: None,
                        Skill: None,
                        AttemptOf: None,
                        Driven: None,
                        Workflow: None,
                        Attachments: None,
                    },
                },
            )
            .await?;
        let Named = match &Source.Name {
            Some(Name) => Name.clone(),
            None => Cut(&Outcome.Input.replace('\n', " "), 120),
        };
        self.Store
            .LabelSession(
                &Started.SessionId,
                &ArmillaryProtocol::SessionLabels {
                    Name: Some(Cut(&format!("Reflection · {Named}"), 190)),
                    Tags: vec!["Reflection".into()],
                },
            )
            .await?;
        Ok(())
    }

    /// The entries recalled for the Run and the lessons naming one of `Tools`,
    /// in each archive the Run binds, with their state.
    async fn ReflectedEntries(
        &self,
        Snapshot: &SessionSnapshot,
        Tools: &[String],
    ) -> Result<Vec<Value>> {
        let Some(Archives) = Snapshot.MemoryArchives.as_ref() else {
            return Ok(vec![]);
        };
        let mut Listed = vec![];
        for (Alias, Archive) in Archives {
            let mut Ids: Vec<String> = Snapshot
                .SourceMemoryContext
                .iter()
                .flat_map(|Context| &Context.Recalls)
                .filter(|Recall| &Recall.Memory == Alias)
                .flat_map(|Recall| &Recall.Selections)
                .map(|Selection| Selection.Citation.Source.SourceId.clone())
                .filter(|Id| ArmillaryServerPorts::Memory::IsEntry(Id))
                .collect();
            Ids.extend(
                self.Store
                    .MemoryLessonsFor(Archive, Tools, LessonsPerTool * Tools.len() as u64)
                    .await?,
            );
            let mut Seen = std::collections::BTreeSet::new();
            Ids.retain(|Id| Seen.insert(Id.clone()));
            let mut States = self.Store.MemoryEntryStates(Archive, &Ids).await?;
            for (Id, Revision, Content) in self.Store.MemoryEntriesById(Archive, &Ids).await? {
                let State: Option<MemoryEntryState> = States.remove(&Id);
                Listed.push(json!({
                    "Memory": Alias,
                    "Entry": Id,
                    "Revision": Revision,
                    "Content": Content,
                    "State": State,
                }));
            }
        }
        Ok(Listed)
    }
}
