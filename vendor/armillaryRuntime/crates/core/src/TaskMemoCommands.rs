//! The task memo of a Session: what the person asked for in their own words, a
//! summary, the plan and the tasks with their states. The model writes it with
//! `TaskMemo`; a compaction checkpoint keeps the model's copy, which leaves out
//! finished tasks.
use crate::{Fault, Result};
use ArmillaryProtocol::{Message, TaskMemo, TaskMemoInput, TaskMemoQuote, TaskMemoTask};

/// The tool that reads and writes the memo.
pub const TOOL: &str = "TaskMemo";
/// The Session event that holds each revision of the memo.
pub const EVENT: &str = "extension.taskMemo.updated";
/// The whole memo, encoded.
const MEMO_BYTES: usize = 8192;
/// One quote; a longer message keeps its beginning.
const QUOTE_BYTES: usize = 2048;
const QUOTES: usize = 8;
const OPEN_TASKS: usize = 50;
/// Finished tasks kept for the console; older ones are removed.
const FINISHED_TASKS: usize = 100;

fn limit(message: &str) -> Fault {
    Fault::new("taskMemo.limit", message.to_owned())
}
fn finished(task: &TaskMemoTask) -> bool {
    matches!(task.state.as_str(), "done" | "dropped")
}

/// The quote of a person's message and its whole text: the text is cut at
/// `QUOTE_BYTES` on a character boundary. A message without the person's text
/// (a tool result, an injected context) gives nothing.
pub fn quote(message: &Message) -> Option<(TaskMemoQuote, String)> {
    if message.role != "user" || message.source.is_some() || message.skill.is_some() {
        return None;
    }
    let text: Vec<&str> = message
        .blocks
        .iter()
        .filter(|block| block.kind == "text")
        .filter_map(|block| block.text.as_deref())
        .collect();
    let text = text.join("\n");
    if text.trim().is_empty() {
        return None;
    }
    let mut end = text.len().min(QUOTE_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let quote = TaskMemoQuote {
        messageId: message.id.clone(),
        truncated: end < text.len(),
        text: text[..end].to_owned(),
    };
    Some((quote, text))
}

/// The memo after `input`: present fields replace the stored ones, `quotes`
/// (copied from the messages `input.quote` names, in order) are added unless
/// already quoted, and `input.unquote` removes quotes.
pub fn apply(
    current: Option<TaskMemo>,
    input: &TaskMemoInput,
    quotes: Vec<TaskMemoQuote>,
) -> Result<TaskMemo> {
    let mut memo = current.unwrap_or(TaskMemo {
        revision: 0,
        summary: None,
        plan: None,
        tasks: vec![],
        finished: None,
        quotes: vec![],
    });
    memo.revision += 1;
    if let Some(summary) = &input.summary {
        memo.summary = Some(summary.clone()).filter(|text| !text.is_empty());
    }
    if let Some(plan) = &input.plan {
        memo.plan = Some(plan.clone()).filter(|text| !text.is_empty());
    }
    if let Some(tasks) = &input.tasks {
        let mut seen = std::collections::BTreeSet::new();
        if tasks.iter().any(|task| !seen.insert(task.id.as_str())) {
            return Err(Fault::new(
                "tool.invalidArguments",
                "Task IDs must be unique",
            ));
        }
        // Finished tasks the update leaves out stay for the console.
        let kept: Vec<TaskMemoTask> = memo
            .tasks
            .iter()
            .filter(|task| finished(task) && !seen.contains(task.id.as_str()))
            .cloned()
            .collect();
        memo.tasks = kept.into_iter().chain(tasks.iter().cloned()).collect();
    }
    let removed: Vec<&String> = input.unquote.iter().flatten().collect();
    memo.quotes
        .retain(|quote| !removed.contains(&&quote.messageId));
    for quote in quotes {
        if !memo
            .quotes
            .iter()
            .any(|kept| kept.messageId == quote.messageId)
        {
            memo.quotes.push(quote);
        }
    }
    if memo.quotes.len() > QUOTES {
        return Err(limit("A task memo holds at most 8 quotes"));
    }
    if memo.tasks.iter().filter(|task| !finished(task)).count() > OPEN_TASKS {
        return Err(limit("A task memo holds at most 50 open tasks"));
    }
    let mut excess = memo
        .tasks
        .iter()
        .filter(|task| finished(task))
        .count()
        .saturating_sub(FINISHED_TASKS);
    memo.tasks.retain(|task| {
        if excess > 0 && finished(task) {
            excess -= 1;
            return false;
        }
        true
    });
    memo.finished = None;
    if crate::StableJson::toVec(&modelCopy(&memo))
        .expect("memo")
        .len()
        > MEMO_BYTES
    {
        return Err(limit("A task memo is at most 8 KB"));
    }
    Ok(memo)
}

/// The memo as the model sees it: open tasks only, with the count of the
/// finished ones.
pub fn modelCopy(memo: &TaskMemo) -> TaskMemo {
    let finishedCount = memo.tasks.iter().filter(|task| finished(task)).count() as u64;
    TaskMemo {
        tasks: memo
            .tasks
            .iter()
            .filter(|task| !finished(task))
            .cloned()
            .collect(),
        finished: (finishedCount > 0).then_some(finishedCount),
        ..memo.clone()
    }
}

/// The message the model's history holds after a compaction summary. Its ID
/// shares the summary's `compaction:` prefix, so whatever treats the summary
/// as no original history treats the memo alike.
pub fn message(checkpoint: &str, memo: &TaskMemo) -> Message {
    let mut message = crate::textMessage(
        "user",
        crate::StableJson::toString(&serde_json::json!({ "taskMemo": memo })).expect("memo"),
    );
    message.id = format!("compaction:{checkpoint}:taskMemo");
    message
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn task(id: &str, state: &str) -> TaskMemoTask {
        TaskMemoTask {
            id: id.into(),
            title: format!("task {id}"),
            state: state.into(),
        }
    }
    fn update(tasks: Vec<TaskMemoTask>) -> TaskMemoInput {
        TaskMemoInput {
            operation: "update".into(),
            summary: Some("summary".into()),
            plan: None,
            tasks: Some(tasks),
            quote: None,
            unquote: None,
        }
    }

    #[test]
    fn finishedTasksStayForTheConsoleAndLeaveTheModelsCopy() {
        let first = apply(
            None,
            &update(vec![task("1", "inProgress"), task("2", "pending")]),
            vec![],
        )
        .unwrap();
        let second = apply(
            Some(first),
            &update(vec![task("1", "done"), task("2", "inProgress")]),
            vec![],
        )
        .unwrap();
        // The next update lists only open tasks; the finished one is kept.
        let third = apply(
            Some(second),
            &update(vec![task("2", "inProgress"), task("3", "pending")]),
            vec![],
        )
        .unwrap();
        assert_eq!(third.revision, 3);
        assert_eq!(third.tasks.len(), 3);
        let copy = modelCopy(&third);
        assert_eq!(
            copy.tasks
                .iter()
                .map(|task| task.id.as_str())
                .collect::<Vec<_>>(),
            ["2", "3"]
        );
        assert_eq!(copy.finished, Some(1));
    }

    #[test]
    fn quotesAreVerbatimBoundedAndUnique() {
        let mut message = crate::textMessage("user", "先做个小功能，任务备忘录".repeat(200));
        message.id = "m1".into();
        let (quoted, _) = quote(&message).unwrap();
        assert!(quoted.truncated && quoted.text.len() <= QUOTE_BYTES);
        assert!(quote(&crate::textMessage("assistant", "x")).is_none());
        let memo = apply(None, &update(vec![]), vec![quoted.clone(), quoted]).unwrap();
        assert_eq!(memo.quotes.len(), 1);
    }

    #[test]
    fn boundsAreRefused() {
        let many: Vec<_> = (0..51)
            .map(|index| task(&index.to_string(), "pending"))
            .collect();
        assert_eq!(
            apply(None, &update(many), vec![]).unwrap_err().code,
            "taskMemo.limit"
        );
        let twice = vec![task("1", "pending"), task("1", "done")];
        assert_eq!(
            apply(None, &update(twice), vec![]).unwrap_err().code,
            "tool.invalidArguments"
        );
    }
}
