//! What a Host's hooks may say about a tool call and about an Agent that
//! stops. A hook only tightens: no verdict approves a call or grants a tool.
use crate::*;

/// How often the stop hooks may have one execution continue.
pub const StopContinuations: u64 = 8;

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
    async fn PreToolUse(&self, Context: &SessionContext, Call: &ToolCall) -> Result<HookVerdict>;
    /// Asked after the call's result is durable; the notices are for the model.
    async fn PostToolUse(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Result: &ToolResult,
    ) -> Result<Vec<HookNotice>>;
    /// Asked when an answer calls no tool. Notices make the Agent continue;
    /// `continuations` counts how often that already happened.
    async fn Stop(
        &self,
        Context: &SessionContext,
        Text: &str,
        Continuations: u64,
    ) -> Result<Vec<HookNotice>>;
}

/// A Runtime without hooks.
pub struct NoHooks;
#[async_trait]
impl HookHost for NoHooks {
    async fn PreToolUse(&self, _Context: &SessionContext, _Call: &ToolCall) -> Result<HookVerdict> {
        Ok(HookVerdict::Proceed)
    }
    async fn PostToolUse(
        &self,
        _Context: &SessionContext,
        _Call: &ToolCall,
        _Result: &ToolResult,
    ) -> Result<Vec<HookNotice>> {
        Ok(vec![])
    }
    async fn Stop(
        &self,
        _Context: &SessionContext,
        _Text: &str,
        _Continuations: u64,
    ) -> Result<Vec<HookNotice>> {
        Ok(vec![])
    }
}

/// The `InputSource.kind` of a message a hook wrote.
pub const HookSource: &str = "Hook";

/// Whether a hook wrote this message. Such a message is neither a person's
/// statement nor the Agent's, so memory does not collect it.
pub fn WroteMessage(Message: &Message) -> bool {
    Message
        .Source
        .as_ref()
        .is_some_and(|Source| Source.Kind == HookSource)
}

fn Message(Notice: &HookNotice) -> Result<Message> {
    let Now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|Error| Fault::New("Hook.Clock", Error.to_string()))?;
    Ok(Message {
        Source: Some(InputSource {
            Kind: HookSource.into(),
            TaskId: Notice.Hook.clone(),
            NominalUnixMs: Now.as_millis() as u64,
            SessionId: None,
            InReplyTo: None,
        }),
        ..TextMessage("User", Notice.Message.clone())
    })
}

impl Runtime {
    pub(crate) async fn AppendNotices(
        &self,
        Context: &SessionContext,
        Journal: &dyn TranscriptJournal,
        Notices: &[HookNotice],
    ) -> Result<()> {
        for Notice in Notices {
            let Message = Message(Notice)?;
            loop {
                Context.Control.SafePoint(Journal).await?;
                match Journal.AppendMessage(&Message).await {
                    // The Session paused in between; the checkpoint waits for it.
                    Err(Error) if Error.Code == "Agent.Paused" => {
                        Journal.Checkpoint("Dispatch").await?;
                    }
                    Result => {
                        Result?;
                        break;
                    }
                }
            }
        }
        Ok(())
    }
    /// Whether the stop hooks gave the finished answer another turn.
    pub async fn ContinuesAfterStop(
        &self,
        Context: &SessionContext,
        Journal: &dyn TranscriptJournal,
        Continuations: u64,
    ) -> Result<bool> {
        if Continuations >= StopContinuations {
            return Ok(false);
        }
        let Messages = Journal.Messages().await?;
        let Text: String = Messages
            .iter()
            .rfind(|Message| Message.Role == "Assistant")
            .into_iter()
            .flat_map(|Message| &Message.Blocks)
            .filter(|Block| Block.Kind == "Text")
            .filter_map(|Block| Block.Text.as_deref())
            .collect();
        let Notices = self.Hooks.Stop(Context, &Text, Continuations).await?;
        self.AppendNotices(Context, Journal, &Notices).await?;
        Ok(!Notices.is_empty())
    }
}
