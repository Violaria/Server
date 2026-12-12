//! Background summaries preserve their program counter and original input budget.
use crate::Gateway::Operations::RemoteModelRequest;
use crate::*;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SummaryStep {
    pub Input: Vec<Message>,
    pub End: u64,
    pub Measurement: Option<ContextMeasurement>,
    pub SampleId: String,
    pub Tokens: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SummaryProgram {
    pub Id: String,
    pub Original: RemoteModelRequest,
    pub Request: CompactionRequest,
    pub Automatic: bool,
    pub AutomaticId: Option<String>,
    pub SourceDigest: String,
    pub Split: u64,
    pub Before: ContextMeasurement,
    pub Total: u64,
    pub PerCall: u64,
    pub Chunked: bool,
    pub SourceBytes: u64,
    pub SerializedDigest: Option<String>,
    pub Summary: String,
    pub Used: u64,
    pub Steps: Vec<CompactionChunk>,
    pub Pending: Option<SummaryStep>,
    pub Done: bool,
    /// The selection on the summary Route that samples the summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub SummarySelectionId: Option<String>,
}
impl SummaryProgram {
    pub fn Selection(&self) -> Option<&str> {
        self.Original
            .GatewaySelection
            .as_ref()
            .map(|Selection| Selection.Intent.Id.as_str())
    }
    /// The selection summary samplings are reserved under.
    pub fn Sampling(&self) -> Option<&str> {
        self.SummarySelectionId
            .as_deref()
            .or_else(|| self.Selection())
    }
    pub fn NextBudget(&self) -> u64 {
        self.PerCall.min(self.Total.saturating_sub(self.Used))
    }
    pub fn Offset(&self) -> u64 {
        self.Steps.last().map_or(0, |Step| Step.EndByte)
    }
    pub fn Completed(&self, Output: &ModelOutput) -> Result<Self> {
        let Step = self
            .Pending
            .as_ref()
            .ok_or_else(|| Fault::New("Compaction.Program", "Summary has no pending step"))?;
        let (Text, Used) = ChunkedCompaction::SummaryText(Output, Step.Tokens)?;
        let mut Next = self.clone();
        Next.Summary = Text;
        Next.Used = Next
            .Used
            .checked_add(Used)
            .filter(|Sum| *Sum <= Next.Total)
            .ok_or_else(|| {
                Fault::New(
                    "Budget.Output",
                    "Summary exceeds its original aggregate allowance",
                )
            })?;
        if let Some(Measurement) = &Step.Measurement {
            Next.Steps.push(CompactionChunk {
                StartByte: self.Offset(),
                EndByte: Step.End,
                Measurement: Measurement.clone(),
                OutputTokens: Used,
            });
        }
        Next.Done = !self.Chunked || Step.End == self.SourceBytes;
        Next.Pending = None;
        Ok(Next)
    }
}
