//! What a model reads in the last turn its budget allows.
use crate::{Message, SessionContext, textMessage};

const NOTICE: &str = "Notice from Armillary, not from the user: this is your last turn on this task. No result of a tool called now would reach you, so call none. Answer now: what is done, what you found out, and what remains to be done.";

/// Ends the messages of the last turn with the notice, so that the turn brings
/// an answer rather than a call whose result nothing reads. The first turn has
/// nothing to report.
pub(crate) fn announce(
    context: &SessionContext,
    messages: &mut Vec<Message>,
    turns: u64,
    maxTurns: u64,
) {
    if turns == 0 || turns + 1 < maxTurns || context.snapshot.toolDefinitions.is_empty() {
        return;
    }
    let mut notice = textMessage("user", NOTICE);
    // A resumed turn repeats the request it reserved, down to the message.
    notice.id = format!("lastTurn:{}", context.runId);
    messages.push(notice);
}
