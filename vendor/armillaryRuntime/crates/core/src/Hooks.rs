//! What a Host's hooks may say about a tool call and about an Agent that
//! stops. A hook only tightens: no verdict approves a call or grants a tool.
use crate::*;

/// How often the stop hooks may have one execution continue.
pub const STOP_CONTINUATIONS: u64 = 8;

pub enum HookVerdict {
    /// No hook objects; the Recipe's own rules decide.
    Proceed,
    /// A person must approve the call, whatever the Recipe says.
    Ask(HookNotice),
    /// The call is refused; the fault is its result.
    Refuse(Fault),
}

#[async_trait]
pub trait HookHost: Send + Sync {
    /// Asked before the call is prepared. A hook that fails refuses the call;
    /// the only error is a cancelled execution.
    async fn preToolUse(&self, context: &SessionContext, call: &ToolCall) -> Result<HookVerdict>;
    /// Asked after the call's result is durable; the notices are for the model.
    async fn postToolUse(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        result: &ToolResult,
    ) -> Result<Vec<HookNotice>>;
    /// Asked when an answer calls no tool. Notices make the Agent continue;
    /// `continuations` counts how often that already happened.
    async fn stop(
        &self,
        context: &SessionContext,
        text: &str,
        continuations: u64,
    ) -> Result<Vec<HookNotice>>;
}

/// A Runtime without hooks.
pub struct NoHooks;
#[async_trait]
impl HookHost for NoHooks {
    async fn preToolUse(&self, _context: &SessionContext, _call: &ToolCall) -> Result<HookVerdict> {
        Ok(HookVerdict::Proceed)
    }
    async fn postToolUse(
        &self,
        _context: &SessionContext,
        _call: &ToolCall,
        _result: &ToolResult,
    ) -> Result<Vec<HookNotice>> {
        Ok(vec![])
    }
    async fn stop(
        &self,
        _context: &SessionContext,
        _text: &str,
        _continuations: u64,
    ) -> Result<Vec<HookNotice>> {
        Ok(vec![])
    }
}

/// The `InputSource.kind` of a message a hook wrote.
pub const HOOK_SOURCE: &str = "hook";

/// Whether a hook wrote this message. Such a message is neither a person's
/// statement nor the Agent's, so memory does not collect it.
pub fn wroteMessage(message: &Message) -> bool {
    message
        .source
        .as_ref()
        .is_some_and(|source| source.kind == HOOK_SOURCE)
}

fn message(notice: &HookNotice) -> Result<Message> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| Fault::new("hook.clock", error.to_string()))?;
    Ok(Message {
        source: Some(InputSource {
            kind: HOOK_SOURCE.into(),
            taskId: notice.hook.clone(),
            nominalUnixMs: now.as_millis() as u64,
        }),
        ..textMessage("user", notice.message.clone())
    })
}

impl Runtime {
    pub(crate) async fn appendNotices(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        notices: &[HookNotice],
    ) -> Result<()> {
        for notice in notices {
            let message = message(notice)?;
            loop {
                context.control.safePoint(journal).await?;
                match journal.appendMessage(&message).await {
                    // The Session paused in between; the checkpoint waits for it.
                    Err(error) if error.code == "agent.paused" => {
                        journal.checkpoint("dispatch").await?;
                    }
                    result => {
                        result?;
                        break;
                    }
                }
            }
        }
        Ok(())
    }
    /// Whether the stop hooks gave the finished answer another turn.
    pub(crate) async fn continuesAfterStop(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        continuations: u64,
    ) -> Result<bool> {
        if continuations >= STOP_CONTINUATIONS {
            return Ok(false);
        }
        let messages = journal.messages().await?;
        let text: String = messages
            .iter()
            .rfind(|message| message.role == "assistant")
            .into_iter()
            .flat_map(|message| &message.blocks)
            .filter(|block| block.kind == "text")
            .filter_map(|block| block.text.as_deref())
            .collect();
        let notices = self.hooks.stop(context, &text, continuations).await?;
        self.appendNotices(context, journal, &notices).await?;
        Ok(!notices.is_empty())
    }
}
