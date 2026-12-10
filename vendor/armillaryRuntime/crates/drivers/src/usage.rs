//! Native field semantics belong to each adapter, never to the gateway router.
use armillaryCore::gateway::accounting::opaqueUsage;
use armillaryProtocol::*;
use serde_json::Value;

/// The normalized metric for input tokens served from a provider cache.
const CACHE_READ: &str = "cacheRead";

fn count(usage: &mut GatewayUsage, metric: &str, unit: &str, value: &Value, parent: Option<&str>) {
    let value = value
        .as_u64()
        .filter(|amount| *amount < 1_000_000_000_000_000_000);
    let value = value.filter(|amount| {
        parent.is_none_or(|parent| {
            usage
                .quantities
                .iter()
                .find(|quantity| quantity.metric == parent)
                .and_then(|quantity| quantity.quantity.as_ref())
                .and_then(|quantity| quantity.parse::<u64>().ok())
                .is_none_or(|total| *amount <= total)
        })
    });
    usage.quantities.push(GatewayUsageQuantity {
        metric: metric.into(),
        unit: unit.into(),
        quantity: value.map(|amount| amount.to_string()),
        provenance: if value.is_some() {
            GatewayUsageProvenance::Reported
        } else {
            GatewayUsageProvenance::Unavailable
        },
        includedIn: parent.map(str::to_owned),
    });
}
pub(crate) fn chat(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    count(&mut usage, "input", "token", &raw["prompt_tokens"], None);
    count(
        &mut usage,
        "output",
        "token",
        &raw["completion_tokens"],
        None,
    );
    for (metric, parent, value) in [
        (
            CACHE_READ,
            "input",
            &raw["prompt_tokens_details"]["cached_tokens"],
        ),
        (
            "reasoning",
            "output",
            &raw["completion_tokens_details"]["reasoning_tokens"],
        ),
    ] {
        if !value.is_null() {
            count(&mut usage, metric, "token", value, Some(parent));
        }
    }
    usage
}
/// Candidate plus thinking tokens. Gemini omits a zero count, and a response whose
/// output budget went entirely to thinking reports no candidate count at all.
pub(crate) fn geminiOutput(raw: &Value) -> Option<u64> {
    let candidates = raw.get("candidatesTokenCount");
    let thoughts = raw.get("thoughtsTokenCount");
    if candidates.is_none() && thoughts.is_none() {
        return None;
    }
    let part = |value: Option<&Value>| value.map_or(Some(0), Value::as_u64);
    part(candidates)?.checked_add(part(thoughts)?)
}
pub(crate) fn gemini(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    let output = geminiOutput(raw);
    count(&mut usage, "input", "token", &raw["promptTokenCount"], None);
    count(
        &mut usage,
        "output",
        "token",
        &serde_json::json!(output),
        None,
    );
    // Gemini omits zero counts, so a usage without a cache count read no cache.
    if raw.get("promptTokenCount").is_some() {
        let cached = raw
            .get("cachedContentTokenCount")
            .cloned()
            .unwrap_or(serde_json::json!(0));
        count(&mut usage, CACHE_READ, "token", &cached, Some("input"));
    }
    if raw.get("thoughtsTokenCount").is_some() {
        count(
            &mut usage,
            "reasoning",
            "token",
            &raw["thoughtsTokenCount"],
            Some("output"),
        );
    }
    usage
}
/// Usage of an OpenAI Images response: text and image input, and image output.
pub(crate) fn openAiImages(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    count(&mut usage, "input", "token", &raw["input_tokens"], None);
    let images = &raw["input_tokens_details"]["image_tokens"];
    if !images.is_null() {
        count(
            &mut usage,
            "imageInputTokens",
            "token",
            images,
            Some("input"),
        );
    }
    count(&mut usage, "output", "token", &raw["output_tokens"], None);
    // An image model's output is images; details name the text part when there is one.
    let details = &raw["output_tokens_details"];
    let images = match (&details["image_tokens"], raw["output_tokens"].as_u64()) {
        (Value::Null, Some(output)) => details["text_tokens"]
            .as_u64()
            .map_or(Some(output), |text| output.checked_sub(text))
            .map_or(Value::Null, Value::from),
        (images, _) => images.clone(),
    };
    count(
        &mut usage,
        "imageOutputTokens",
        "token",
        &images,
        Some("output"),
    );
    usage
}
/// Tokens of one modality in Gemini's per-modality details.
fn modality(details: &Value, name: &str) -> Value {
    details.as_array().map_or(Value::from(0), |items| {
        items
            .iter()
            .filter(|item| {
                item["modality"]
                    .as_str()
                    .is_some_and(|modality| modality.eq_ignore_ascii_case(name))
            })
            .try_fold(0u64, |sum, item| {
                item["tokenCount"]
                    .as_u64()
                    .and_then(|count| sum.checked_add(count))
            })
            .map_or(Value::Null, Value::from)
    })
}
/// Usage of Gemini image output: its token counts with the image tokens of the prompt and candidates.
pub(crate) fn geminiImages(raw: &Value) -> GatewayUsage {
    let mut usage = gemini(raw);
    if raw.get("promptTokenCount").is_some() {
        let images = modality(&raw["promptTokensDetails"], "IMAGE");
        count(
            &mut usage,
            "imageInputTokens",
            "token",
            &images,
            Some("input"),
        );
    }
    let images = modality(&raw["candidatesTokensDetails"], "IMAGE");
    count(
        &mut usage,
        "imageOutputTokens",
        "token",
        &images,
        Some("output"),
    );
    usage
}
/// Usage of a Realtime response: text input with its cached part, output with its audio part.
pub(crate) fn openAiRealtime(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    count(&mut usage, "input", "token", &raw["input_tokens"], None);
    count(&mut usage, "output", "token", &raw["output_tokens"], None);
    count(
        &mut usage,
        "cacheRead",
        "token",
        &raw["input_token_details"]["cached_tokens"],
        Some("input"),
    );
    count(
        &mut usage,
        "audioOutputTokens",
        "token",
        &raw["output_token_details"]["audio_tokens"],
        Some("output"),
    );
    usage
}
/// Usage of an OpenAI transcription: its tokens, or the seconds of audio it was billed for.
pub(crate) fn openAiTranscription(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    if raw["type"] == "duration" {
        let seconds = raw["seconds"]
            .as_f64()
            .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
            .map_or(Value::Null, |seconds| Value::from(seconds.ceil() as u64));
        count(&mut usage, "audioSeconds", "second", &seconds, None);
    } else {
        count(&mut usage, "input", "token", &raw["input_tokens"], None);
        count(&mut usage, "output", "token", &raw["output_tokens"], None);
    }
    usage
}
/// Usage of Gemini speech output: its token counts with the audio tokens of the candidates.
pub(crate) fn geminiSpeech(raw: &Value) -> GatewayUsage {
    let mut usage = gemini(raw);
    let audio = modality(&raw["candidatesTokensDetails"], "AUDIO");
    count(
        &mut usage,
        "audioOutputTokens",
        "token",
        &audio,
        Some("output"),
    );
    usage
}
/// Tokens of one modality in an interaction's per-modality usage.
fn interactionModality(details: &Value, name: &str) -> Value {
    details.as_array().map_or(Value::from(0), |items| {
        items
            .iter()
            .filter(|item| {
                item["modality"]
                    .as_str()
                    .is_some_and(|modality| modality.eq_ignore_ascii_case(name))
            })
            .try_fold(0u64, |sum, item| {
                item["tokens"]
                    .as_u64()
                    .and_then(|count| sum.checked_add(count))
            })
            .map_or(Value::Null, Value::from)
    })
}
/// Usage of a Gemini interaction that made a video: input and output tokens with the video tokens of the output.
pub(crate) fn geminiVideo(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    count(
        &mut usage,
        "input",
        "token",
        &raw["total_input_tokens"],
        None,
    );
    let output = raw["total_output_tokens"]
        .as_u64()
        .map(|output| output.saturating_add(raw["total_thought_tokens"].as_u64().unwrap_or(0)));
    count(
        &mut usage,
        "output",
        "token",
        &serde_json::json!(output),
        None,
    );
    if !raw["total_thought_tokens"].is_null() {
        count(
            &mut usage,
            "reasoning",
            "token",
            &raw["total_thought_tokens"],
            Some("output"),
        );
    }
    // Without a per-modality breakdown the model's output is the video itself.
    let video = match &raw["output_tokens_by_modality"] {
        Value::Array(_) => interactionModality(&raw["output_tokens_by_modality"], "video"),
        _ => raw["total_output_tokens"].clone(),
    };
    count(
        &mut usage,
        "videoOutputTokens",
        "token",
        &video,
        Some("output"),
    );
    usage
}
pub(crate) fn responses(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    count(&mut usage, "input", "token", &raw["input_tokens"], None);
    count(&mut usage, "output", "token", &raw["output_tokens"], None);
    for (metric, parent, value) in [
        (
            CACHE_READ,
            "input",
            &raw["input_tokens_details"]["cached_tokens"],
        ),
        (
            "reasoning",
            "output",
            &raw["output_tokens_details"]["reasoning_tokens"],
        ),
    ] {
        if !value.is_null() {
            count(&mut usage, metric, "token", value, Some(parent));
        }
    }
    usage
}
/// Usage of a whole Responses response: its token counts and the web searches it ran.
/// Usage of a Gemini request that offers no tools, such as a transcription:
/// it runs no search, so a model priced for searches counts none.
pub(crate) fn geminiWithoutTools(raw: &Value) -> GatewayUsage {
    let mut usage = gemini(raw);
    count(
        &mut usage,
        "webSearch",
        "request",
        &serde_json::json!(0),
        None,
    );
    usage
}
pub(crate) fn responsesWithTools(response: &Value) -> GatewayUsage {
    let mut usage = responses(&response["usage"]);
    let searches = response["output"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| {
            item["type"] == "web_search_call"
                && item["action"]["type"]
                    .as_str()
                    .is_none_or(|kind| kind == "search")
        })
        .count() as u64;
    // The output lists every search call of the response, so none means zero.
    count(
        &mut usage,
        "webSearch",
        "request",
        &serde_json::json!(searches),
        None,
    );
    // OpenAI bills code interpreter by container session. The usage reports no
    // count, so each container a call of this response ran in counts once; a
    // container reused from an earlier response is counted again. The output
    // lists every code interpreter call as well, so none means zero.
    let containers: std::collections::BTreeSet<&str> = response["output"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item["type"] == "code_interpreter_call")
        .filter_map(|item| item["container_id"].as_str())
        .collect();
    count(
        &mut usage,
        "codeContainers",
        "request",
        &serde_json::json!(containers.len() as u64),
        None,
    );
    usage
}
pub(crate) fn deepseek(raw: &Value) -> GatewayUsage {
    let mut usage = chat(raw);
    // DeepSeek reports cache hits at the top level, unlike OpenAI token details.
    if !raw["prompt_cache_hit_tokens"].is_null() {
        usage
            .quantities
            .retain(|quantity| quantity.metric != CACHE_READ);
        count(
            &mut usage,
            CACHE_READ,
            "token",
            &raw["prompt_cache_hit_tokens"],
            Some("input"),
        );
    }
    if !raw["prompt_cache_miss_tokens"].is_null() {
        count(
            &mut usage,
            "cacheMiss",
            "token",
            &raw["prompt_cache_miss_tokens"],
            Some("input"),
        );
    }
    usage
}
pub(crate) fn embedding(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    count(&mut usage, "input", "token", &raw["prompt_tokens"], None);
    usage
}
pub(crate) fn ollamaEmbed(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    count(
        &mut usage,
        "input",
        "token",
        &raw["prompt_eval_count"],
        None,
    );
    count(
        &mut usage,
        "duration",
        "nanosecond",
        &raw["total_duration"],
        None,
    );
    if !raw["load_duration"].is_null() {
        count(
            &mut usage,
            "load_duration",
            "nanosecond",
            &raw["load_duration"],
            Some("duration"),
        );
    }
    usage
}

pub(crate) fn ollamaChat(raw: &Value) -> GatewayUsage {
    // Ollama places counters alongside the private message, not in a usage
    // object. Only accounting fields may enter the gateway's public ledger.
    let counters: serde_json::Map<String, Value> = [
        "prompt_eval_count",
        "eval_count",
        "total_duration",
        "load_duration",
        "prompt_eval_cached_count",
        "prompt_eval_duration",
        "eval_duration",
    ]
    .into_iter()
    .filter_map(|key| raw.get(key).map(|value| (key.into(), value.clone())))
    .collect();
    let mut usage = ollamaEmbed(&Value::Object(counters));
    count(&mut usage, "output", "token", &raw["eval_count"], None);
    for (field, metric, unit, parent) in [
        ("prompt_eval_cached_count", CACHE_READ, "token", "input"),
        (
            "prompt_eval_duration",
            "promptDuration",
            "nanosecond",
            "duration",
        ),
        (
            "eval_duration",
            "generationDuration",
            "nanosecond",
            "duration",
        ),
    ] {
        if !raw[field].is_null() {
            count(&mut usage, metric, unit, &raw[field], Some(parent));
        }
    }
    usage
}

pub(crate) fn rerank(raw: &Value) -> GatewayUsage {
    let mut usage = opaqueUsage(raw);
    // Rerank counters arrive in a `usage` object or, without one, at the top level.
    let native = raw.get("usage").unwrap_or(raw);
    if !native["prompt_tokens"].is_null() {
        count(&mut usage, "input", "token", &native["prompt_tokens"], None);
    }
    for (field, metric, unit) in [
        ("search_units", "search", "searchUnit"),
        ("input_tokens", "billedInput", "token"),
    ] {
        let value = &raw["meta"]["billed_units"][field];
        if !value.is_null() {
            count(&mut usage, metric, unit, value, None);
        }
    }
    usage
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn codeInterpreterContainersCountOncePerResponse() {
        let response = json!({"usage":{"input_tokens":10,"output_tokens":2},"output":[
            {"type":"code_interpreter_call","container_id":"cntr_a"},
            {"type":"code_interpreter_call","container_id":"cntr_a"},
            {"type":"code_interpreter_call","container_id":"cntr_b"},
            {"type":"message"}]});
        let usage = responsesWithTools(&response);
        armillaryCore::gateway::validateUsage(&usage).unwrap();
        let containers = usage
            .quantities
            .iter()
            .find(|quantity| quantity.metric == "codeContainers")
            .unwrap();
        assert_eq!(containers.quantity.as_deref(), Some("2"));
        let transcription =
            geminiWithoutTools(&json!({"promptTokenCount":3,"candidatesTokenCount":1}));
        let searches = transcription
            .quantities
            .iter()
            .find(|quantity| quantity.metric == "webSearch")
            .unwrap();
        assert_eq!(searches.quantity.as_deref(), Some("0"));
        let none =
            responsesWithTools(&json!({"usage":{"input_tokens":1,"output_tokens":1},"output":[]}));
        let zero = none
            .quantities
            .iter()
            .find(|quantity| quantity.metric == "codeContainers")
            .unwrap();
        assert_eq!(zero.quantity.as_deref(), Some("0"));
    }
    #[test]
    fn nativeUnitsMissingValuesAndInclusionArePreserved() {
        let raw = json!({"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":80},"completion_tokens_details":{"reasoning_tokens":12},"provider_extra":{"opaque":true},"total_tokens":120});
        let usage = chat(&raw);
        armillaryCore::gateway::validateUsage(&usage).unwrap();
        assert_eq!(usage.quantities.len(), 4);
        assert_eq!(usage.quantities[2].includedIn.as_deref(), Some("input"));
        assert_eq!(usage.quantities[3].includedIn.as_deref(), Some("output"));
        assert_eq!(usage.raw.unwrap()["native"], raw);
        let missing = chat(&json!({"completion_tokens":20}));
        assert_eq!(missing.quantities[0].quantity, None);
        assert_eq!(
            missing.quantities[0].provenance,
            GatewayUsageProvenance::Unavailable
        );
        let invalid =
            chat(&json!({"prompt_tokens":10,"prompt_tokens_details":{"cached_tokens":11}}));
        assert_eq!(invalid.quantities[2].quantity, None);
        let ollama = ollamaEmbed(
            &json!({"prompt_eval_count":4,"total_duration":1200000000,"load_duration":200000000}),
        );
        armillaryCore::gateway::validateUsage(&ollama).unwrap();
        assert_eq!(ollama.quantities[1].unit, "nanosecond");
        assert_eq!(ollama.quantities[2].includedIn.as_deref(), Some("duration"));
        let ranked = rerank(
            &json!({"usage":{"prompt_tokens":45},"meta":{"billed_units":{"search_units":2}}}),
        );
        assert_eq!(ranked.quantities[1].unit, "searchUnit");
        assert_eq!(ranked.quantities[1].quantity.as_deref(), Some("2"));
        assert_eq!(embedding(&json!({})).quantities[0].quantity, None);
    }
    #[test]
    fn oversizedRawUsageHasBoundedEvidenceWithoutLosingCounts() {
        let raw = json!({"prompt_tokens":10,"opaque":"x".repeat(20000)});
        let usage = chat(&raw);
        armillaryCore::gateway::validateUsage(&usage).unwrap();
        assert_eq!(usage.quantities[0].quantity.as_deref(), Some("10"));
        assert_eq!(usage.raw.unwrap()["native"]["omitted"], true);
    }
    #[test]
    fn imageTokensAreIncludedInTheirSide() {
        let find = |usage: &GatewayUsage, metric: &str| {
            usage
                .quantities
                .iter()
                .find(|q| q.metric == metric)
                .map(|q| (q.quantity.clone(), q.includedIn.clone()))
        };
        let openAi = openAiImages(&serde_json::json!({"input_tokens":330,
            "input_tokens_details":{"text_tokens":30,"image_tokens":300},"output_tokens":1056}));
        assert_eq!(
            find(&openAi, "imageInputTokens"),
            Some((Some("300".into()), Some("input".into())))
        );
        assert_eq!(
            find(&openAi, "imageOutputTokens"),
            Some((Some("1056".into()), Some("output".into())))
        );
        let gemini = geminiImages(
            &serde_json::json!({"promptTokenCount":268,"candidatesTokenCount":1120,
            "promptTokensDetails":[{"modality":"TEXT","tokenCount":10},{"modality":"IMAGE","tokenCount":258}],
            "candidatesTokensDetails":[{"modality":"IMAGE","tokenCount":1120}]}),
        );
        assert_eq!(
            find(&gemini, "imageInputTokens"),
            Some((Some("258".into()), Some("input".into())))
        );
        assert_eq!(
            find(&gemini, "imageOutputTokens"),
            Some((Some("1120".into()), Some("output".into())))
        );
    }
    #[test]
    fn geminiThinkingOnlyResponseCountsThoughtsAsOutput() {
        let usage = gemini(&json!({"promptTokenCount":498,"thoughtsTokenCount":64}));
        armillaryCore::gateway::validateUsage(&usage).unwrap();
        let output = usage
            .quantities
            .iter()
            .find(|q| q.metric == "output")
            .unwrap();
        assert_eq!(output.quantity.as_deref(), Some("64"));
    }
}
