//! Cohere-compatible `/v1/rerank`.
use super::*;
use std::collections::BTreeSet;

/// Rankings a rerank call asks for: its `topN`, which may not exceed the
/// candidates, or every candidate when the call states none.
fn RankedCount(Input: &Value, Candidates: usize) -> Result<u64> {
    match Input.get("TopN") {
        Some(Requested) => Requested
            .as_u64()
            .filter(|Limit| *Limit > 0 && *Limit <= Candidates as u64)
            .ok_or_else(|| InvalidInput("TopN must not exceed the candidate count")),
        None => Ok(Candidates as u64),
    }
}
pub struct CohereRerank {
    pub Transport: Arc<HttpTransport>,
}
impl Provider for CohereRerank {
    const Id: &'static str = "Cohere-Rerank";
    const Capability: &'static str = "Text.Rerank";
    /// Cohere API "Errors" page: 401 invalid token, 429 rate limit.
    const Refusals: &'static [u16] = &[401, 429];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Request(
        &self,
        Resolved: &ResolvedCapability,
        Model: &str,
        Input: &Value,
    ) -> Result<(String, Value)> {
        let Query = Text(&Input["Query"])?;
        let Documents = TextArray(&Input["Documents"])?;
        if Input.as_object().is_none_or(|Object| {
            Object
                .keys()
                .any(|Key| !["Query", "Documents", "TopN"].contains(&Key.as_str()))
        }) {
            return Err(InvalidInput("Unknown rerank input field"));
        }
        let TopN = RankedCount(Input, Documents.len())?;
        Ok((
            crate::ApiUrl(&Resolved.Instance.Endpoint, "rerank"),
            json!({"model":Model,"query":Query,"documents":Documents,"top_n":TopN,"return_documents":false}),
        ))
    }
    /// Billed units arrive in `meta`, beside the token usage object.
    fn Usage(&self, Body: &Value) -> Value {
        // A response without a usage object reports no counters.
        let Usage = Body.get("usage").map_or_else(|| json!({}), Clone::clone);
        match Body.get("meta") {
            Some(Meta) => json!({"usage":Usage,"meta":Meta}),
            None => Usage,
        }
    }
    fn Output(
        &self,
        _Resolved: &ResolvedCapability,
        Input: &Value,
        Body: &Value,
    ) -> Result<(Value, Value)> {
        let Count = TextArray(&Input["Documents"])?.len();
        let Expected = RankedCount(Input, Count)? as usize;
        let Rows = Body["results"]
            .as_array()
            .filter(|Items| Items.len() == Expected)
            .ok_or_else(|| InvalidOutput("Ranking count differs from requested count"))?;
        let mut Seen = BTreeSet::new();
        let mut Previous = f64::INFINITY;
        let mut Rankings = Vec::new();
        for Row in Rows {
            let Index = Row["index"]
                .as_u64()
                .filter(|Index| *Index < Count as u64)
                .ok_or_else(|| InvalidOutput("Ranking index is out of bounds"))?;
            let Score = Row["relevance_score"]
                .as_f64()
                .filter(|Score| Score.is_finite())
                .ok_or_else(|| InvalidOutput("Ranking score is not finite"))?;
            if !Seen.insert(Index) || Score > Previous {
                return Err(InvalidOutput("Rankings are duplicated or out of order"));
            }
            Previous = Score;
            Rankings.push(json!({"Index":Index,"Score":Score}));
        }
        let Data = json!({"Rankings":Rankings});
        Ok((Data.clone(), Data))
    }
}
ImplementCapabilityDriver!(CohereRerank, SpecializedInference, crate::Usage::Rerank);
