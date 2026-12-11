//! What a model reads in the last turn its budget allows.
use crate::{Message, SessionContext, TextMessage};

const NoticeText: &str = "Notice from Armillary, not from the user: this is your last turn on this task. No result of a tool called now would reach you, so call none. Answer now: what is done, what you found out, and what remains to be done.";

/// Ends the messages of the last turn with the notice, so that the turn brings
/// an answer rather than a call whose result nothing reads. The first turn has
/// nothing to report.
pub(crate) fn Announce(
    Context: &SessionContext,
    Messages: &mut Vec<Message>,
    Turns: u64,
    MaxTurns: u64,
) {
    if Turns == 0 || Turns + 1 < MaxTurns || Context.Snapshot.ToolDefinitions.is_empty() {
        return;
    }
    let mut Notice = TextMessage("User", NoticeText);
    // A resumed turn repeats the request it reserved, down to the message.
    Notice.Id = format!("lastTurn:{}", Context.RunId);
    Messages.push(Notice);
}
