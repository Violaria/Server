//! Cohere-compatible `/v1/rerank`.
use super::*;
use std::collections::BTreeSet;

/// Rankings a rerank call asks for: its `topN`, which may not exceed the
/// candidates, or every candidate when the call states none.
fn rankedCount(input: &Value, candidates: usize) -> Result<u64> {
    match input.get("topN") {
        Some(requested) => requested
            .as_u64()
            .filter(|limit| *limit > 0 && *limit <= candidates as u64)
            .ok_or_else(|| invalidInput("topN must not exceed the candidate count")),
        None => Ok(candidates as u64),
    }
}
pub struct CohereRerank {
    pub transport: Arc<HttpTransport>,
}
impl Provider for CohereRerank {
    const ID: &'static str = "Cohere-Rerank";
    const CAPABILITY: &'static str = "text.rerank";
    /// Cohere API "Errors" page: 401 invalid token, 429 rate limit.
    const REFUSALS: &'static [u16] = &[401, 429];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn request(
        &self,
        resolved: &ResolvedCapability,
        model: &str,
        input: &Value,
    ) -> Result<(String, Value)> {
        let query = text(&input["query"])?;
        let documents = textArray(&input["documents"])?;
        if input.as_object().is_none_or(|object| {
            object
                .keys()
                .any(|key| !["query", "documents", "topN"].contains(&key.as_str()))
        }) {
            return Err(invalidInput("Unknown rerank input field"));
        }
        let topN = rankedCount(input, documents.len())?;
        Ok((
            crate::apiUrl(&resolved.instance.endpoint, "rerank"),
            json!({"model":model,"query":query,"documents":documents,"top_n":topN,"return_documents":false}),
        ))
    }
    /// Billed units arrive in `meta`, beside the token usage object.
    fn usage(&self, body: &Value) -> Value {
        // A response without a usage object reports no counters.
        let usage = body.get("usage").cloned().unwrap_or_else(|| json!({}));
        match body.get("meta") {
            Some(meta) => json!({"usage":usage,"meta":meta}),
            None => usage,
        }
    }
    fn output(
        &self,
        _resolved: &ResolvedCapability,
        input: &Value,
        body: &Value,
    ) -> Result<(Value, Value)> {
        let count = textArray(&input["documents"])?.len();
        let expected = rankedCount(input, count)? as usize;
        let rows = body["results"]
            .as_array()
            .filter(|items| items.len() == expected)
            .ok_or_else(|| invalidOutput("Ranking count differs from requested count"))?;
        let mut seen = BTreeSet::new();
        let mut previous = f64::INFINITY;
        let mut rankings = Vec::new();
        for row in rows {
            let index = row["index"]
                .as_u64()
                .filter(|index| *index < count as u64)
                .ok_or_else(|| invalidOutput("Ranking index is out of bounds"))?;
            let score = row["relevance_score"]
                .as_f64()
                .filter(|score| score.is_finite())
                .ok_or_else(|| invalidOutput("Ranking score is not finite"))?;
            if !seen.insert(index) || score > previous {
                return Err(invalidOutput("Rankings are duplicated or out of order"));
            }
            previous = score;
            rankings.push(json!({"index":index,"score":score}));
        }
        let data = json!({"rankings":rankings});
        Ok((data.clone(), data))
    }
}
capabilityDriver!(CohereRerank, crate::usage::rerank);
