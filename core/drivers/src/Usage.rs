//! Native field semantics belong to each adapter, never to the gateway router.
use ArmillaryProtocol::*;
use ArmillaryServerPorts::Gateway::Accounting::OpaqueUsage;
use serde_json::Value;

/// The normalized metric for input tokens served from a provider cache.
const CacheRead: &str = "CacheRead";

/// Only propagate bounded tier identifiers, never arbitrary provider metadata.
pub(crate) fn Tier(Raw: &Value) -> Option<String> {
    let Value = if Raw["speed"] == "fast" {
        "fast"
    } else {
        Raw.get("service_tier")
            .or_else(|| Raw.get("serviceTier"))?
            .as_str()?
    };
    if Value.is_empty()
        || Value.len() > 64
        || !Value
            .bytes()
            .all(|Byte| Byte.is_ascii_alphanumeric() || b"_-".contains(&Byte))
    {
        return Some("unknown".into());
    }
    Some(Value.to_ascii_lowercase())
}

fn Count(Usage: &mut GatewayUsage, Metric: &str, Unit: &str, Value: &Value, Parent: Option<&str>) {
    let Value = Value
        .as_u64()
        .filter(|Amount| *Amount < 1_000_000_000_000_000_000);
    let Value = Value.filter(|Amount| {
        Parent.is_none_or(|Parent| {
            Usage
                .Quantities
                .iter()
                .find(|Quantity| Quantity.Metric == Parent)
                .and_then(|Quantity| Quantity.Quantity.as_ref())
                .and_then(|Quantity| Quantity.parse::<u64>().ok())
                .is_none_or(|Total| *Amount <= Total)
        })
    });
    Usage.Quantities.push(GatewayUsageQuantity {
        Metric: Metric.into(),
        Unit: Unit.into(),
        Quantity: Value.map(|Amount| Amount.to_string()),
        Provenance: if Value.is_some() {
            GatewayUsageProvenance::Reported
        } else {
            GatewayUsageProvenance::Unavailable
        },
        IncludedIn: Parent.map(str::to_owned),
    });
}
pub(crate) fn Chat(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Usage.ReportedTier = Tier(Raw);
    Count(&mut Usage, "Input", "Token", &Raw["prompt_tokens"], None);
    Count(
        &mut Usage,
        "Output",
        "Token",
        &Raw["completion_tokens"],
        None,
    );
    for (Metric, Parent, Value) in [
        (
            CacheRead,
            "Input",
            &Raw["prompt_tokens_details"]["cached_tokens"],
        ),
        (
            "Reasoning",
            "Output",
            &Raw["completion_tokens_details"]["reasoning_tokens"],
        ),
    ] {
        if !Value.is_null() {
            Count(&mut Usage, Metric, "Token", Value, Some(Parent));
        }
    }
    Usage
}
/// Usage of a set of decisions: the tokens of their completions and the questions answered or refused.
pub(crate) fn Decisions(Raw: &Value) -> GatewayUsage {
    let mut Usage = Chat(Raw);
    Count(&mut Usage, "Decisions", "Question", &Raw["Questions"], None);
    Usage
}
/// Usage of a generated piece of audio: one request and the seconds it lasts.
pub(crate) fn GeneratedAudio(Raw: &Value) -> GatewayUsage {
    let mut Usage = Gemini(&Raw["usageMetadata"]);
    Usage.Raw = OpaqueUsage(Raw).Raw;
    Count(
        &mut Usage,
        "Request",
        "Request",
        &serde_json::json!(1),
        None,
    );
    Count(
        &mut Usage,
        "AudioSeconds",
        "Second",
        &Raw["AudioSeconds"],
        None,
    );
    Usage
}
/// Usage of a local speech service: one request and the seconds of audio it returned.
pub(crate) fn SpokenAudio(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Count(
        &mut Usage,
        "Request",
        "Request",
        &serde_json::json!(1),
        None,
    );
    Count(
        &mut Usage,
        "AudioSeconds",
        "Second",
        &Raw["AudioSeconds"],
        None,
    );
    Usage
}
/// Candidate plus thinking tokens. Gemini omits a zero count, and a response whose
/// output budget went entirely to thinking reports no candidate count at all.
pub(crate) fn GeminiOutput(Raw: &Value) -> Option<u64> {
    let Candidates = Raw.get("candidatesTokenCount");
    let Thoughts = Raw.get("thoughtsTokenCount");
    if Candidates.is_none() && Thoughts.is_none() {
        return None;
    }
    let Part = |Value: Option<&Value>| Value.map_or(Some(0), Value::as_u64);
    Part(Candidates)?.checked_add(Part(Thoughts)?)
}
pub(crate) fn Gemini(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Usage.ReportedTier = Tier(Raw);
    let Output = GeminiOutput(Raw);
    Count(&mut Usage, "Input", "Token", &Raw["promptTokenCount"], None);
    Count(
        &mut Usage,
        "Output",
        "Token",
        &serde_json::json!(Output),
        None,
    );
    // Gemini omits zero counts, so a usage without a cache count read no cache.
    if Raw.get("promptTokenCount").is_some() {
        let Cached = Raw
            .get("cachedContentTokenCount")
            .map_or_else(|| serde_json::json!(0), Clone::clone);
        Count(&mut Usage, CacheRead, "Token", &Cached, Some("Input"));
    }
    if Raw.get("thoughtsTokenCount").is_some() {
        Count(
            &mut Usage,
            "Reasoning",
            "Token",
            &Raw["thoughtsTokenCount"],
            Some("Output"),
        );
    }
    Usage
}
/// Storage of a provider cache: `tokens` kept for `seconds`, in token-hours
/// rounded up to millionths.
pub(crate) fn CacheStorage(Usage: &mut GatewayUsage, Tokens: u64, Seconds: u64) {
    let Product = u128::from(Tokens) * u128::from(Seconds);
    let (mut Whole, Fraction) = (Product / 3600, (Product % 3600 * 1_000_000).div_ceil(3600));
    let Fraction = if Fraction == 1_000_000 {
        Whole += 1;
        0
    } else {
        Fraction
    };
    let Quantity = (Whole < 1_000_000_000_000_000_000).then(|| {
        if Fraction == 0 {
            Whole.to_string()
        } else {
            format!("{Whole}.{Fraction:06}")
                .trim_end_matches('0')
                .to_owned()
        }
    });
    Usage.Quantities.push(GatewayUsageQuantity {
        Metric: "CacheStorage".into(),
        Unit: "TokenHour".into(),
        Provenance: if Quantity.is_some() {
            GatewayUsageProvenance::Estimated
        } else {
            GatewayUsageProvenance::Unavailable
        },
        Quantity,
        IncludedIn: None,
    });
}
/// Usage of an OpenAI Images response: text and image input, and image output.
pub(crate) fn OpenAiImages(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Count(&mut Usage, "Input", "Token", &Raw["input_tokens"], None);
    let Images = &Raw["input_tokens_details"]["image_tokens"];
    if !Images.is_null() {
        Count(
            &mut Usage,
            "ImageInputTokens",
            "Token",
            Images,
            Some("Input"),
        );
    }
    Count(&mut Usage, "Output", "Token", &Raw["output_tokens"], None);
    // An image model's output is images; details name the text part when there is one.
    let Details = &Raw["output_tokens_details"];
    let Images = match (&Details["image_tokens"], Raw["output_tokens"].as_u64()) {
        (Value::Null, Some(Output)) => Details["text_tokens"]
            .as_u64()
            .map_or(Some(Output), |Text| Output.checked_sub(Text))
            .map_or(Value::Null, Value::from),
        (Images, _) => Images.clone(),
    };
    Count(
        &mut Usage,
        "ImageOutputTokens",
        "Token",
        &Images,
        Some("Output"),
    );
    Usage
}
/// Tokens of one modality in Gemini's per-modality details.
fn Modality(Details: &Value, Name: &str) -> Value {
    Details.as_array().map_or(Value::from(0), |Items| {
        Items
            .iter()
            .filter(|Item| {
                Item["modality"]
                    .as_str()
                    .is_some_and(|Modality| Modality.eq_ignore_ascii_case(Name))
            })
            .try_fold(0u64, |Sum, Item| {
                Item["tokenCount"]
                    .as_u64()
                    .and_then(|Count| Sum.checked_add(Count))
            })
            .map_or(Value::Null, Value::from)
    })
}
/// Usage of Gemini image output: its token counts with the image tokens of the prompt and candidates.
pub(crate) fn GeminiImages(Raw: &Value) -> GatewayUsage {
    let mut Usage = Gemini(Raw);
    if Raw.get("promptTokenCount").is_some() {
        let Images = Modality(&Raw["promptTokensDetails"], "IMAGE");
        Count(
            &mut Usage,
            "ImageInputTokens",
            "Token",
            &Images,
            Some("Input"),
        );
    }
    let Images = Modality(&Raw["candidatesTokensDetails"], "IMAGE");
    Count(
        &mut Usage,
        "ImageOutputTokens",
        "Token",
        &Images,
        Some("Output"),
    );
    Usage
}
/// Usage of a Realtime response: text input with its cached part, output with its audio part.
pub(crate) fn OpenAiRealtime(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Count(&mut Usage, "Input", "Token", &Raw["input_tokens"], None);
    Count(&mut Usage, "Output", "Token", &Raw["output_tokens"], None);
    Count(
        &mut Usage,
        "CacheRead",
        "Token",
        &Raw["input_token_details"]["cached_tokens"],
        Some("Input"),
    );
    Count(
        &mut Usage,
        "AudioOutputTokens",
        "Token",
        &Raw["output_token_details"]["audio_tokens"],
        Some("Output"),
    );
    // Uncached audio input; cached audio is already part of the cache reads.
    let Details = &Raw["input_token_details"];
    let Audio = match (
        Details["audio_tokens"].as_u64(),
        Details["cached_tokens_details"]["audio_tokens"].as_u64(),
    ) {
        (Some(Audio), Some(Cached)) => Value::from(Audio.saturating_sub(Cached)),
        (Some(Audio), None) => Value::from(Audio),
        (None, _) => Value::Null,
    };
    Count(
        &mut Usage,
        "AudioInputTokens",
        "Token",
        &Audio,
        Some("Input"),
    );
    Usage
}
/// Usage of a provider realtime voice session: the provider's summed token
/// counts with their audio parts, and the seconds of audio each way.
pub(crate) fn RealtimeVoice(Raw: &Value) -> GatewayUsage {
    let Native = &Raw["Usage"];
    let mut Usage = if Raw["Provider"] == "Gemini" {
        // Gemini Live names its reply counts as responses rather than candidates.
        let mut Counts = Native.clone();
        if let Some(Object) = Counts.as_object_mut() {
            if let Some(Value) = Object.remove("responseTokenCount") {
                Object.insert("candidatesTokenCount".into(), Value);
            }
            if let Some(Value) = Object.remove("responseTokensDetails") {
                Object.insert("candidatesTokensDetails".into(), Value);
            }
        }
        let mut Usage = Gemini(&Counts);
        let Input = Modality(&Counts["promptTokensDetails"], "AUDIO");
        let Output = Modality(&Counts["candidatesTokensDetails"], "AUDIO");
        Count(
            &mut Usage,
            "AudioInputTokens",
            "Token",
            &Input,
            Some("Input"),
        );
        Count(
            &mut Usage,
            "AudioOutputTokens",
            "Token",
            &Output,
            Some("Output"),
        );
        Usage
    } else {
        OpenAiRealtime(Native)
    };
    Usage.Raw = OpaqueUsage(Raw).Raw;
    Count(
        &mut Usage,
        "AudioInputSeconds",
        "Second",
        &Raw["InputSeconds"],
        None,
    );
    Count(
        &mut Usage,
        "AudioOutputSeconds",
        "Second",
        &Raw["OutputSeconds"],
        None,
    );
    Usage
}
/// Usage of an OpenAI transcription: its tokens, or the seconds of audio it was billed for.
pub(crate) fn OpenAiTranscription(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    if Raw["type"] == "duration" {
        let Seconds = Raw["seconds"]
            .as_f64()
            .filter(|Seconds| Seconds.is_finite() && *Seconds >= 0.0)
            .map_or(Value::Null, |Seconds| Value::from(Seconds.ceil() as u64));
        Count(&mut Usage, "AudioSeconds", "Second", &Seconds, None);
    } else {
        Count(&mut Usage, "Input", "Token", &Raw["input_tokens"], None);
        Count(&mut Usage, "Output", "Token", &Raw["output_tokens"], None);
    }
    Usage
}
/// Usage of Gemini speech output: its token counts with the audio tokens of the candidates.
pub(crate) fn GeminiSpeech(Raw: &Value) -> GatewayUsage {
    let mut Usage = Gemini(Raw);
    let Audio = Modality(&Raw["candidatesTokensDetails"], "AUDIO");
    Count(
        &mut Usage,
        "AudioOutputTokens",
        "Token",
        &Audio,
        Some("Output"),
    );
    Usage
}
/// Tokens of one modality in an interaction's per-modality usage.
fn InteractionModality(Details: &Value, Name: &str) -> Value {
    Details.as_array().map_or(Value::from(0), |Items| {
        Items
            .iter()
            .filter(|Item| {
                Item["modality"]
                    .as_str()
                    .is_some_and(|Modality| Modality.eq_ignore_ascii_case(Name))
            })
            .try_fold(0u64, |Sum, Item| {
                Item["tokens"]
                    .as_u64()
                    .and_then(|Count| Sum.checked_add(Count))
            })
            .map_or(Value::Null, Value::from)
    })
}
/// H3 charges started seconds of the rendered frame grid, including its minimum length.
pub(crate) fn LocalVideo(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    let Seconds = Raw["Frames"]
        .as_u64()
        .zip(Raw["Fps"].as_u64())
        .filter(|(_, Fps)| *Fps > 0)
        .map(|(Frames, Fps)| Frames.div_ceil(Fps));
    Count(
        &mut Usage,
        "VideoSeconds",
        "Second",
        &serde_json::json!(Seconds),
        None,
    );
    Usage
}
/// Usage of a Gemini interaction that made a video: input and output tokens with the video tokens of the output.
pub(crate) fn GeminiVideo(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Count(
        &mut Usage,
        "Input",
        "Token",
        &Raw["total_input_tokens"],
        None,
    );
    let Output = Raw["total_output_tokens"].as_u64().map(|Output| {
        Output.saturating_add(crate::Usage::TokenCount(&Raw["total_thought_tokens"]))
    });
    Count(
        &mut Usage,
        "Output",
        "Token",
        &serde_json::json!(Output),
        None,
    );
    if !Raw["total_thought_tokens"].is_null() {
        Count(
            &mut Usage,
            "Reasoning",
            "Token",
            &Raw["total_thought_tokens"],
            Some("Output"),
        );
    }
    // Without a per-modality breakdown the model's output is the video itself.
    let Video = match &Raw["output_tokens_by_modality"] {
        Value::Array(_) => InteractionModality(&Raw["output_tokens_by_modality"], "video"),
        _ => Raw["total_output_tokens"].clone(),
    };
    Count(
        &mut Usage,
        "VideoOutputTokens",
        "Token",
        &Video,
        Some("Output"),
    );
    Usage
}
pub(crate) fn Responses(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Usage.ReportedTier = Tier(Raw);
    Count(&mut Usage, "Input", "Token", &Raw["input_tokens"], None);
    Count(&mut Usage, "Output", "Token", &Raw["output_tokens"], None);
    for (Metric, Parent, Value) in [
        (
            CacheRead,
            "Input",
            &Raw["input_tokens_details"]["cached_tokens"],
        ),
        (
            "Reasoning",
            "Output",
            &Raw["output_tokens_details"]["reasoning_tokens"],
        ),
    ] {
        if !Value.is_null() {
            Count(&mut Usage, Metric, "Token", Value, Some(Parent));
        }
    }
    Usage
}
/// Usage of a whole Responses response: its token counts and the web searches it ran.
/// Usage of a Gemini request that offers no tools, such as a transcription:
/// it runs no search, so a model priced for searches counts none.
pub(crate) fn GeminiWithoutTools(Raw: &Value) -> GatewayUsage {
    let mut Usage = Gemini(Raw);
    Count(
        &mut Usage,
        "WebSearch",
        "Request",
        &serde_json::json!(0),
        None,
    );
    Usage
}
pub(crate) fn ResponsesWithTools(Response: &Value) -> GatewayUsage {
    let mut Usage = Responses(&Response["usage"]);
    Usage.ReportedTier = Tier(Response).or(Usage.ReportedTier);
    let Searches = Response["output"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|Item| {
            Item["type"] == "web_search_call"
                && Item["action"]["type"]
                    .as_str()
                    .is_none_or(|Kind| Kind == "search")
        })
        .count() as u64;
    // The output lists every search call of the response, so none means zero.
    Count(
        &mut Usage,
        "WebSearch",
        "Request",
        &serde_json::json!(Searches),
        None,
    );
    // OpenAI bills code interpreter by container session. The usage reports no
    // count, so each container a call of this response ran in counts once; a
    // container reused from an earlier response is counted again. The output
    // lists every code interpreter call as well, so none means zero.
    let Containers: std::collections::BTreeSet<&str> = Response["output"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|Item| Item["type"] == "code_interpreter_call")
        .filter_map(|Item| Item["container_id"].as_str())
        .collect();
    Count(
        &mut Usage,
        "CodeContainers",
        "Request",
        &serde_json::json!(Containers.len() as u64),
        None,
    );
    Usage
}
pub(crate) fn Deepseek(Raw: &Value) -> GatewayUsage {
    let mut Usage = Chat(Raw);
    // DeepSeek reports cache hits at the top level, unlike OpenAI token details.
    if !Raw["prompt_cache_hit_tokens"].is_null() {
        Usage
            .Quantities
            .retain(|Quantity| Quantity.Metric != CacheRead);
        Count(
            &mut Usage,
            CacheRead,
            "Token",
            &Raw["prompt_cache_hit_tokens"],
            Some("Input"),
        );
    }
    if !Raw["prompt_cache_miss_tokens"].is_null() {
        Count(
            &mut Usage,
            "CacheMiss",
            "Token",
            &Raw["prompt_cache_miss_tokens"],
            Some("Input"),
        );
    }
    Usage
}
pub(crate) fn Embedding(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Count(&mut Usage, "Input", "Token", &Raw["prompt_tokens"], None);
    Usage
}
pub(crate) fn OllamaEmbed(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    Count(
        &mut Usage,
        "Input",
        "Token",
        &Raw["prompt_eval_count"],
        None,
    );
    Count(
        &mut Usage,
        "Duration",
        "Nanosecond",
        &Raw["total_duration"],
        None,
    );
    if !Raw["load_duration"].is_null() {
        Count(
            &mut Usage,
            "load_duration",
            "Nanosecond",
            &Raw["load_duration"],
            Some("Duration"),
        );
    }
    Usage
}

pub(crate) fn OllamaChat(Raw: &Value) -> GatewayUsage {
    // Ollama places counters alongside the private message, not in a usage
    // object. Only accounting fields may enter the gateway's public ledger.
    let Counters: serde_json::Map<String, Value> = [
        "prompt_eval_count",
        "eval_count",
        "total_duration",
        "load_duration",
        "prompt_eval_cached_count",
        "prompt_eval_duration",
        "eval_duration",
    ]
    .into_iter()
    .filter_map(|Key| Raw.get(Key).map(|Value| (Key.into(), Value.clone())))
    .collect();
    let mut Usage = OllamaEmbed(&Value::Object(Counters));
    Count(&mut Usage, "Output", "Token", &Raw["eval_count"], None);
    for (Field, Metric, Unit, Parent) in [
        ("prompt_eval_cached_count", CacheRead, "Token", "Input"),
        (
            "prompt_eval_duration",
            "PromptDuration",
            "Nanosecond",
            "Duration",
        ),
        (
            "eval_duration",
            "GenerationDuration",
            "Nanosecond",
            "Duration",
        ),
    ] {
        if !Raw[Field].is_null() {
            Count(&mut Usage, Metric, Unit, &Raw[Field], Some(Parent));
        }
    }
    Usage
}

pub(crate) fn Rerank(Raw: &Value) -> GatewayUsage {
    let mut Usage = OpaqueUsage(Raw);
    // Rerank counters arrive in a `usage` object or, without one, at the top level.
    let Native = match Raw.get("usage") {
        Some(Explicit) => Explicit,
        // Some providers return the usage object at the top level.
        None => Raw,
    };
    if !Native["prompt_tokens"].is_null() {
        Count(&mut Usage, "Input", "Token", &Native["prompt_tokens"], None);
    }
    for (Field, Metric, Unit) in [
        ("search_units", "Search", "SearchUnit"),
        ("input_tokens", "BilledInput", "Token"),
    ] {
        let Value = &Raw["meta"]["billed_units"][Field];
        if !Value.is_null() {
            Count(&mut Usage, Metric, Unit, Value, None);
        }
    }
    Usage
}

/// Grok bills X posts and profiles independently of the number of calls.
/// Retain the original usage (including cost_in_usd_ticks) for reconciliation.
pub(crate) fn Grok(Response: &Value) -> GatewayUsage {
    let mut U = Responses(&Response["usage"]);
    U.ReportedTier = Some(
        if Tier(Response).or(U.ReportedTier).as_deref() == Some("priority") {
            "priority"
        } else {
            "standard"
        }
        .into(),
    );
    let D = &Response["usage"]["server_side_tool_usage_details"];
    let Items = Response["output"].as_array().into_iter().flatten();
    for (Metric, Field, Unit, Types) in [
        (
            "WebSearch",
            "web_search_calls",
            "Request",
            &["web_search_call"][..],
        ),
        (
            "XSearch",
            "x_search_calls",
            "Request",
            &["x_search_call"][..],
        ),
        (
            "CodeExecution",
            "code_interpreter_calls",
            "Request",
            &["code_execution_call", "code_interpreter_call"][..],
        ),
    ] {
        let Observed = Value::from(
            Items
                .clone()
                .filter(|I| I["type"].as_str().is_some_and(|Kind| Types.contains(&Kind)))
                .count(),
        );
        Count(
            &mut U,
            Metric,
            Unit,
            D.get(Field).map_or(&Observed, std::convert::identity),
            None,
        );
    }
    let HasSearch = U
        .Quantities
        .iter()
        .any(|Q| Q.Metric == "XSearch" && Q.Quantity.as_deref() != Some("0"));
    for (Metric, Field, Unit) in [
        ("XPostsFetched", "x_posts_fetched", "Post"),
        ("XUsersFetched", "x_users_fetched", "Profile"),
    ] {
        if HasSearch || D.get(Field).is_some() {
            Count(&mut U, Metric, Unit, &D[Field], None);
        }
    }
    U
}
pub(crate) fn Meta(Response: &Value) -> GatewayUsage {
    let mut U = Responses(&Response["usage"]);
    let Queries: usize = Response["output"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|I| {
            I["type"] == "web_search_call"
                && I["action"]["type"].as_str().is_none_or(|T| T == "search")
        })
        .map(|I| {
            I["action"]["queries"]
                .as_array()
                .map_or(1, |Q| Q.len().max(1))
        })
        .sum();
    Count(&mut U, "WebSearch", "Request", &Value::from(Queries), None);
    U
}

/// A missing optional token breakdown contributes nothing to its total.
pub(crate) fn TokenCount(Entry: &serde_json::Value) -> u64 {
    Entry.as_u64().unwrap_or(0)
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn LocalSpeechCountsTheRequestAndItsSeconds() {
        let Usage = SpokenAudio(&json!({"AudioSeconds":7}));
        ArmillaryServerPorts::Gateway::ValidateUsage(&Usage).unwrap();
        let Count = |Name: &str| {
            Usage
                .Quantities
                .iter()
                .find(|Q| Q.Metric == Name)
                .and_then(|Q| Q.Quantity.clone())
        };
        assert_eq!(Count("Request").as_deref(), Some("1"));
        assert_eq!(Count("AudioSeconds").as_deref(), Some("7"));
    }
    #[test]
    fn VideoUsesTheRenderedGridOrProviderModalitiesWithoutChargingOutputTwice() {
        let Price = |Metric: &str, Unit: &str, Rate: &str, Exclude: &[&str]| {
            serde_json::from_value(json!({
            "Id":Metric,"Revision":1,"Instance":{"Id":"video"},"Metric":Metric,
            "Unit":Unit,"PricePerUnit":Rate,"Currency":"USD","EffectiveFromUnixMs":0,"ExcludeMetrics":Exclude
        })).unwrap()
        };
        use ArmillaryServerPorts::Gateway::Accounting::Estimate;
        let Local = LocalVideo(&json!({"Frames":124,"Fps":24}));
        assert_eq!(
            Estimate(&[Price("VideoSeconds", "Second", "0.1", &[])], &Local)[0]
                .Amount
                .as_deref(),
            Some("0.6")
        );
        assert_eq!(LocalVideo(&json!({})).Quantities[0].Quantity, None);
        let Prices = [
            Price("Input", "Token", "0.01", &[]),
            Price("Output", "Token", "0.02", &["VideoOutputTokens"]),
            Price("VideoOutputTokens", "Token", "0.03", &[]),
        ];
        let Usage = GeminiVideo(
            &json!({"total_input_tokens":2,"total_output_tokens":10,"total_thought_tokens":1,"output_tokens_by_modality":[{"modality":"video","tokens":8}]}),
        );
        ArmillaryServerPorts::Gateway::ValidateUsage(&Usage).unwrap();
        let Costs = Estimate(&Prices, &Usage);
        assert_eq!(Costs[0].Provenance, "Estimated");
        assert_eq!(Costs[0].Amount.as_deref(), Some("0.32"));
    }
    #[test]
    fn CodeInterpreterContainersCountOncePerResponse() {
        let Response = json!({"usage":{"input_tokens":10,"output_tokens":2},"output":[
            {"type":"code_interpreter_call","container_id":"cntr_a"},
            {"type":"code_interpreter_call","container_id":"cntr_a"},
            {"type":"code_interpreter_call","container_id":"cntr_b"},
            {"type":"message"}]});
        let Usage = ResponsesWithTools(&Response);
        ArmillaryServerPorts::Gateway::ValidateUsage(&Usage).unwrap();
        let Containers = Usage
            .Quantities
            .iter()
            .find(|Quantity| Quantity.Metric == "CodeContainers")
            .unwrap();
        assert_eq!(Containers.Quantity.as_deref(), Some("2"));
        let Transcription =
            GeminiWithoutTools(&json!({"promptTokenCount":3,"candidatesTokenCount":1}));
        let Searches = Transcription
            .Quantities
            .iter()
            .find(|Quantity| Quantity.Metric == "WebSearch")
            .unwrap();
        assert_eq!(Searches.Quantity.as_deref(), Some("0"));
        let Empty =
            ResponsesWithTools(&json!({"usage":{"input_tokens":1,"output_tokens":1},"output":[]}));
        let Zero = Empty
            .Quantities
            .iter()
            .find(|Quantity| Quantity.Metric == "CodeContainers")
            .unwrap();
        assert_eq!(Zero.Quantity.as_deref(), Some("0"));
    }
    #[test]
    fn NativeUnitsMissingValuesAndInclusionArePreserved() {
        let Raw = json!({"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":80},"completion_tokens_details":{"reasoning_tokens":12},"provider_extra":{"opaque":true},"total_tokens":120});
        let Usage = Chat(&Raw);
        ArmillaryServerPorts::Gateway::ValidateUsage(&Usage).unwrap();
        assert_eq!(Usage.Quantities.len(), 4);
        assert_eq!(Usage.Quantities[2].IncludedIn.as_deref(), Some("Input"));
        assert_eq!(Usage.Quantities[3].IncludedIn.as_deref(), Some("Output"));
        assert_eq!(Usage.Raw.unwrap()["Native"], Raw);
        let Missing = Chat(&json!({"completion_tokens":20}));
        assert_eq!(Missing.Quantities[0].Quantity, None);
        assert_eq!(
            Missing.Quantities[0].Provenance,
            GatewayUsageProvenance::Unavailable
        );
        let Invalid =
            Chat(&json!({"prompt_tokens":10,"prompt_tokens_details":{"cached_tokens":11}}));
        assert_eq!(Invalid.Quantities[2].Quantity, None);
        let Ollama = OllamaEmbed(
            &json!({"prompt_eval_count":4,"total_duration":1200000000,"load_duration":200000000}),
        );
        ArmillaryServerPorts::Gateway::ValidateUsage(&Ollama).unwrap();
        assert_eq!(Ollama.Quantities[1].Unit, "Nanosecond");
        assert_eq!(Ollama.Quantities[2].IncludedIn.as_deref(), Some("Duration"));
        let Ranked = Rerank(
            &json!({"usage":{"prompt_tokens":45},"meta":{"billed_units":{"search_units":2}}}),
        );
        assert_eq!(Ranked.Quantities[1].Unit, "SearchUnit");
        assert_eq!(Ranked.Quantities[1].Quantity.as_deref(), Some("2"));
        assert_eq!(Embedding(&json!({})).Quantities[0].Quantity, None);
    }
    #[test]
    fn OversizedRawUsageHasBoundedEvidenceWithoutLosingCounts() {
        let Raw = json!({"prompt_tokens":10,"opaque":"x".repeat(20000)});
        let Usage = Chat(&Raw);
        ArmillaryServerPorts::Gateway::ValidateUsage(&Usage).unwrap();
        assert_eq!(Usage.Quantities[0].Quantity.as_deref(), Some("10"));
        assert_eq!(Usage.Raw.unwrap()["Native"]["Omitted"], true);
    }
    #[test]
    fn ImageTokensAreIncludedInTheirSide() {
        let Find = |Usage: &GatewayUsage, Metric: &str| {
            Usage
                .Quantities
                .iter()
                .find(|Q| Q.Metric == Metric)
                .map(|Q| (Q.Quantity.clone(), Q.IncludedIn.clone()))
        };
        let OpenAi = OpenAiImages(&serde_json::json!({"input_tokens":330,
            "input_tokens_details":{"text_tokens":30,"image_tokens":300},"output_tokens":1056}));
        assert_eq!(
            Find(&OpenAi, "ImageInputTokens"),
            Some((Some("300".into()), Some("Input".into())))
        );
        assert_eq!(
            Find(&OpenAi, "ImageOutputTokens"),
            Some((Some("1056".into()), Some("Output".into())))
        );
        let Gemini = GeminiImages(
            &serde_json::json!({"promptTokenCount":268,"candidatesTokenCount":1120,
            "promptTokensDetails":[{"modality":"TEXT","tokenCount":10},{"modality":"IMAGE","tokenCount":258}],
            "candidatesTokensDetails":[{"modality":"IMAGE","tokenCount":1120}]}),
        );
        assert_eq!(
            Find(&Gemini, "ImageInputTokens"),
            Some((Some("258".into()), Some("Input".into())))
        );
        assert_eq!(
            Find(&Gemini, "ImageOutputTokens"),
            Some((Some("1120".into()), Some("Output".into())))
        );
    }
    #[test]
    fn GeminiThinkingOnlyResponseCountsThoughtsAsOutput() {
        let Usage = Gemini(&json!({"promptTokenCount":498,"thoughtsTokenCount":64}));
        ArmillaryServerPorts::Gateway::ValidateUsage(&Usage).unwrap();
        let Output = Usage
            .Quantities
            .iter()
            .find(|Q| Q.Metric == "Output")
            .unwrap();
        assert_eq!(Output.Quantity.as_deref(), Some("64"));
    }
}
