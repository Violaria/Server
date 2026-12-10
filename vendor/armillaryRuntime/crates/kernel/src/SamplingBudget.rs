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
    pub id: String,
    pub tokens: u64,
}

#[derive(Clone, Debug)]
pub struct BudgetState {
    pub limitTokens: u64,
    pub ownTokens: u64,
    pub reservedTokens: u64,
    /// Live child allowances plus settled child costs, never their sum twice.
    pub delegatedTokens: u64,
    pub turns: u64,
    pub maxTurns: u64,
    pub deadlineAt: DateTime<Utc>,
}
impl BudgetState {
    pub fn chargedTokens(&self) -> u64 {
        self.ownTokens + self.reservedTokens + self.delegatedTokens
    }
    pub fn remainingTokens(&self) -> u64 {
        self.limitTokens.saturating_sub(self.chargedTokens())
    }
    pub fn deadline(&self) -> Result<tokio::time::Instant> {
        let now: DateTime<Utc> = std::time::SystemTime::now().into();
        let remaining = (self.deadlineAt - now).to_std().map_err(|_| {
            Fault::new(
                "budget.timeout",
                "Execution's original deadline has expired",
            )
        })?;
        Ok(tokio::time::Instant::now() + remaining)
    }
}
