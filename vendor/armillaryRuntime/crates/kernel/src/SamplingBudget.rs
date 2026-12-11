//! Durable output accounting shared by main inference, summaries and delegation.
use crate::*;
use chrono::{DateTime, Utc};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SamplingKind {
    Main,
    Summary,
    /// Automatic mode judging a call.
    Judgment,
}

#[derive(Clone, Debug)]
pub struct SamplingReservation {
    pub Id: String,
    pub Tokens: u64,
}

#[derive(Clone, Debug)]
pub struct BudgetState {
    pub LimitTokens: u64,
    pub OwnTokens: u64,
    pub ReservedTokens: u64,
    /// Live child allowances plus settled child costs, never their sum twice.
    pub DelegatedTokens: u64,
    pub Turns: u64,
    pub MaxTurns: u64,
    pub DeadlineAt: DateTime<Utc>,
}
impl BudgetState {
    pub fn ChargedTokens(&self) -> u64 {
        self.OwnTokens + self.ReservedTokens + self.DelegatedTokens
    }
    pub fn RemainingTokens(&self) -> u64 {
        self.LimitTokens.saturating_sub(self.ChargedTokens())
    }
    pub fn Deadline(&self) -> Result<tokio::time::Instant> {
        let Now: DateTime<Utc> = std::time::SystemTime::now().into();
        let Remaining = (self.DeadlineAt - Now).to_std().map_err(|_| {
            Fault::New(
                "Budget.Timeout",
                "Execution's original deadline has expired",
            )
        })?;
        Ok(tokio::time::Instant::now() + Remaining)
    }
}
