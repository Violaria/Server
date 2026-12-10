//! Whole turns form the unit of trimming. A tool result stays with its call.
use super::*;
use armillaryProtocol::ModelCallMessage;
use std::collections::VecDeque;

#[derive(Default)]
pub struct Dialogue {
    after: Option<String>,
    turns: VecDeque<Vec<ModelCallMessage>>,
    pending: Vec<ModelCallMessage>,
    retainedBytes: usize,
    omittedTurns: usize,
    usage: Option<armillaryProtocol::GatewayUsage>,
}
impl Dialogue {
    pub fn inspect(&self) -> Value {
        json!({"after":self.after,"retainedTurns":self.turns.len(),"omittedTurns":self.omittedTurns,
            "retainedBytes":self.retainedBytes,"pendingMessages":self.pending.len(),"lastUsage":self.usage})
    }
    pub fn after(&self) -> Option<String> {
        self.after.clone()
    }
    pub fn start(&mut self, user: ModelCallMessage) -> Vec<ModelCallMessage> {
        self.pending.clear();
        self.pending.push(user.clone());
        let mut messages = Vec::new();
        if self.after.is_none() {
            messages.extend(self.turns.iter().flatten().cloned());
        }
        messages.push(user);
        messages
    }
    /// The messages of a question beside the conversation, which keeps no trace of it.
    pub fn aside(&self, user: ModelCallMessage) -> Vec<ModelCallMessage> {
        let mut messages = Vec::new();
        if self.after.is_none() {
            messages.extend(self.turns.iter().flatten().cloned());
        }
        messages.push(user);
        messages
    }
    /// What the operator wrote and which tools the model called, oldest first. The first
    /// block of an operator message is their own words; the rest is gathered for them. In the
    /// model's newest message, `next` and the calls after it have not run yet and are left out.
    pub fn transcript(&self, next: &str) -> Vec<Value> {
        let mut entries = Vec::new();
        let newest = self
            .pending
            .iter()
            .rfind(|message| message.role == "assistant");
        for message in self.turns.iter().flatten().chain(&self.pending) {
            let current = newest.is_some_and(|newest| std::ptr::eq(newest, message));
            if message.role == "user" {
                if let Some(text) = message.blocks.first().and_then(|block| block.text.as_ref()) {
                    entries.push(json!({"operator":text}));
                }
            } else {
                for call in message
                    .blocks
                    .iter()
                    .filter_map(|block| block.toolCall.as_ref())
                    .take_while(|call| !current || call.id != next)
                {
                    entries.push(json!({"tool":call.name,"arguments":call.arguments}));
                }
            }
        }
        entries
    }
    pub fn record(&mut self, message: ModelCallMessage) {
        self.pending.push(message);
    }
    pub fn advance(&mut self, call: String, usage: Option<armillaryProtocol::GatewayUsage>) {
        self.after = Some(call);
        self.usage = usage;
    }
    /// Drops the turn in progress. The call it ended on may lack tool results, so
    /// the next turn sends the retained turns again.
    pub fn abandon(&mut self) {
        self.pending.clear();
        self.after = None;
    }
    pub fn finish(&mut self) -> io::Result<()> {
        let bytes = serde_json::to_vec(&self.pending)?.len();
        self.retainedBytes += bytes;
        self.turns.push_back(std::mem::take(&mut self.pending));
        while self.retainedBytes > 512 * 1024 || self.turns.len() > 64 {
            self.dropOldest()?;
        }
        Ok(())
    }
    fn dropOldest(&mut self) -> io::Result<()> {
        if let Some(turn) = self.turns.pop_front() {
            self.retainedBytes -= serde_json::to_vec(&turn)?.len();
            self.omittedTurns += 1;
        }
        Ok(())
    }
    pub fn keep(&mut self, turns: usize) -> io::Result<Value> {
        while self.turns.len() > turns {
            self.dropOldest()?;
        }
        self.after = None;
        Ok(self.inspect())
    }
}
