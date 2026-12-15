//! The task memo of a Session: what the person asked for in their own words, a
//! summary, the plan and the tasks with their states. The model writes it with
//! `TaskMemo`; a compaction checkpoint keeps the model's copy, which leaves out
//! finished tasks.
use crate::{Fault, Result};
use ArmillaryProtocol::{Message, TaskMemo, TaskMemoInput, TaskMemoQuote, TaskMemoTask};

/// The tool that reads and writes the memo.
pub const Tool: &str = "TaskMemo";
/// The Session event that holds each revision of the memo.
pub const Event: &str = "Extension.TaskMemo.Updated";
/// The whole memo, encoded.
const MemoBytes: usize = 8192;
/// One quote; a longer message keeps its beginning.
const QuoteBytes: usize = 2048;
const QuoteCount: usize = 8;
const OpenTasks: usize = 50;
/// Finished tasks kept for the console; older ones are removed.
const FinishedTasks: usize = 100;

fn Limit(Message: &str) -> Fault {
    Fault::New("TaskMemo.Limit", Message.to_owned())
}
fn Finished(Task: &TaskMemoTask) -> bool {
    matches!(Task.State.as_str(), "Done" | "Dropped")
}

/// The quote of a person's message and its whole text: the text is cut at
/// `QuoteBytes` on a character boundary. A message without the person's text
/// (a tool result, an injected context) gives nothing.
pub fn Quote(Message: &Message) -> Option<(TaskMemoQuote, String)> {
    if Message.Role != "User" || Message.Source.is_some() || Message.Skill.is_some() {
        return None;
    }
    let Text: Vec<&str> = Message
        .Blocks
        .iter()
        .filter(|Block| Block.Kind == "Text")
        .filter_map(|Block| Block.Text.as_deref())
        .collect();
    let Text = Text.join("\n");
    if Text.trim().is_empty() {
        return None;
    }
    let mut End = Text.len().min(QuoteBytes);
    while !Text.is_char_boundary(End) {
        End -= 1;
    }
    let Quote = TaskMemoQuote {
        MessageId: Message.Id.clone(),
        Truncated: End < Text.len(),
        Text: Text[..End].to_owned(),
    };
    Some((Quote, Text))
}

/// The memo after `input`: present fields replace the stored ones, `quotes`
/// (copied from the messages `input.quote` names, in order) are added unless
/// already quoted, and `input.unquote` removes quotes.
pub fn Apply(
    Current: Option<TaskMemo>,
    Input: &TaskMemoInput,
    Quotes: Vec<TaskMemoQuote>,
) -> Result<TaskMemo> {
    let mut Memo = match Current {
        Some(Explicit) => Explicit,
        // A new memo starts with an empty unpublished revision.
        None => TaskMemo {
            Revision: 0,
            Summary: None,
            Plan: None,
            Tasks: vec![],
            Finished: None,
            Quotes: vec![],
        },
    };
    Memo.Revision += 1;
    if let Some(Summary) = &Input.Summary {
        Memo.Summary = Some(Summary.clone()).filter(|Text| !Text.is_empty());
    }
    if let Some(Plan) = &Input.Plan {
        Memo.Plan = Some(Plan.clone()).filter(|Text| !Text.is_empty());
    }
    if let Some(Tasks) = &Input.Tasks {
        let mut Seen = std::collections::BTreeSet::new();
        if Tasks.iter().any(|Task| !Seen.insert(Task.Id.as_str())) {
            return Err(Fault::New(
                "Tool.InvalidArguments",
                "Task IDs must be unique",
            ));
        }
        // Finished tasks the update leaves out stay for the console.
        let Kept: Vec<TaskMemoTask> = Memo
            .Tasks
            .iter()
            .filter(|Task| Finished(Task) && !Seen.contains(Task.Id.as_str()))
            .cloned()
            .collect();
        Memo.Tasks = Kept.into_iter().chain(Tasks.iter().cloned()).collect();
    }
    let Removed: Vec<&String> = Input.Unquote.iter().flatten().collect();
    Memo.Quotes
        .retain(|Quote| !Removed.contains(&&Quote.MessageId));
    for Quote in Quotes {
        if !Memo
            .Quotes
            .iter()
            .any(|Kept| Kept.MessageId == Quote.MessageId)
        {
            Memo.Quotes.push(Quote);
        }
    }
    if Memo.Quotes.len() > QuoteCount {
        return Err(Limit("A task memo holds at most 8 quotes"));
    }
    if Memo.Tasks.iter().filter(|Task| !Finished(Task)).count() > OpenTasks {
        return Err(Limit("A task memo holds at most 50 open tasks"));
    }
    let mut Excess = Memo
        .Tasks
        .iter()
        .filter(|Task| Finished(Task))
        .count()
        .saturating_sub(FinishedTasks);
    Memo.Tasks.retain(|Task| {
        if Excess > 0 && Finished(Task) {
            Excess -= 1;
            return false;
        }
        true
    });
    Memo.Finished = None;
    if crate::StableJson::ToVec(&ModelCopy(&Memo))
        .expect("memo")
        .len()
        > MemoBytes
    {
        return Err(Limit("A task memo is at most 8 KB"));
    }
    Ok(Memo)
}

/// The memo as the model sees it: open tasks only, with the count of the
/// finished ones.
pub fn ModelCopy(Memo: &TaskMemo) -> TaskMemo {
    let FinishedCount = Memo.Tasks.iter().filter(|Task| Finished(Task)).count() as u64;
    TaskMemo {
        Tasks: Memo
            .Tasks
            .iter()
            .filter(|Task| !Finished(Task))
            .cloned()
            .collect(),
        Finished: (FinishedCount > 0).then_some(FinishedCount),
        ..Memo.clone()
    }
}

/// The message the model's history holds after a compaction summary. Its ID
/// shares the summary's `compaction:` prefix, so whatever treats the summary
/// as no original history treats the memo alike.
pub fn Message(Checkpoint: &str, Memo: &TaskMemo) -> Message {
    let mut Message = crate::TextMessage(
        "User",
        crate::StableJson::ToString(&serde_json::json!({ "TaskMemo": Memo })).expect("memo"),
    );
    Message.Id = format!("compaction:{Checkpoint}:taskMemo");
    Message
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn Task(Id: &str, State: &str) -> TaskMemoTask {
        TaskMemoTask {
            Id: Id.into(),
            Title: format!("task {Id}"),
            State: State.into(),
        }
    }
    fn Update(Tasks: Vec<TaskMemoTask>) -> TaskMemoInput {
        TaskMemoInput {
            Operation: "Update".into(),
            Summary: Some("Summary".into()),
            Plan: None,
            Tasks: Some(Tasks),
            Quote: None,
            Unquote: None,
        }
    }

    #[test]
    fn FinishedTasksStayForTheConsoleAndLeaveTheModelsCopy() {
        let First = Apply(
            None,
            &Update(vec![Task("1", "InProgress"), Task("2", "Pending")]),
            vec![],
        )
        .unwrap();
        let Second = Apply(
            Some(First),
            &Update(vec![Task("1", "Done"), Task("2", "InProgress")]),
            vec![],
        )
        .unwrap();
        // The next update lists only open tasks; the finished one is kept.
        let Third = Apply(
            Some(Second),
            &Update(vec![Task("2", "InProgress"), Task("3", "Pending")]),
            vec![],
        )
        .unwrap();
        assert_eq!(Third.Revision, 3);
        assert_eq!(Third.Tasks.len(), 3);
        let Copy = ModelCopy(&Third);
        assert_eq!(
            Copy.Tasks
                .iter()
                .map(|Task| Task.Id.as_str())
                .collect::<Vec<_>>(),
            ["2", "3"]
        );
        assert_eq!(Copy.Finished, Some(1));
    }

    #[test]
    fn QuotesAreVerbatimBoundedAndUnique() {
        let mut Message = crate::TextMessage("User", "先做个小功能，任务备忘录".repeat(200));
        Message.Id = "m1".into();
        let (Quoted, _) = Quote(&Message).unwrap();
        assert!(Quoted.Truncated && Quoted.Text.len() <= QuoteBytes);
        assert!(Quote(&crate::TextMessage("Assistant", "x")).is_none());
        let Memo = Apply(None, &Update(vec![]), vec![Quoted.clone(), Quoted]).unwrap();
        assert_eq!(Memo.Quotes.len(), 1);
    }

    #[test]
    fn BoundsAreRefused() {
        let Many: Vec<_> = (0..51)
            .map(|Index| Task(&Index.to_string(), "Pending"))
            .collect();
        assert_eq!(
            Apply(None, &Update(Many), vec![]).unwrap_err().Code,
            "TaskMemo.Limit"
        );
        let Twice = vec![Task("1", "Pending"), Task("1", "Done")];
        assert_eq!(
            Apply(None, &Update(Twice), vec![]).unwrap_err().Code,
            "Tool.InvalidArguments"
        );
    }
}
