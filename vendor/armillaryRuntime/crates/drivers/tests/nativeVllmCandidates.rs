mod nativeSupport;
use armillaryCore::textMessage;
use armillaryDrivers::ModelDriver;
use armillaryProtocol::ModelInferenceResult;
use nativeSupport::*;
use serde_json::{Value, json};

fn configure(fixture: &mut Fixture, streaming: bool) {
    let binding = &mut fixture.context.snapshot.binding;
    binding.recipe.as_mut().unwrap().profile = "candidates".into();
    binding.recipe.as_mut().unwrap().candidateSelection =
        Some(serde_json::from_value(json!({"kind":"index","index":1})).unwrap());
    binding.parameters = json!({"n":2,"max_tokens":32,"stream":streaming});
}
fn choices() -> Vec<Value> {
    vec![
        json!({"index":1,"message":{"role":"assistant","reasoning_content":"reason one","content":"answer one","tool_calls":[{"id":"selected-call","type":"function","function":{"name":"Read","arguments":"{\"path\":\"chosen.txt\"}"}}]},"finish_reason":"tool_calls","logprobs":{"future":true}}),
        json!({"index":0,"message":{"role":"assistant","content":"unselected text"},"finish_reason":"stop"}),
    ]
}
#[tokio::test]
async fn interleavedNativeCandidatesPreserveCompleteRawDataAndIndividualContinuations() {
    for streaming in [false, true] {
        let mut fixture = Fixture::new().await;
        configure(&mut fixture, streaming);
        let raw = if streaming {
            let mut frames = vec![];
            let mut endings = vec![];
            for mut choice in choices() {
                let mut tail = json!({});
                if let Some(calls) = choice["message"]["tool_calls"].as_array_mut() {
                    let mut tails = vec![];
                    for (index, call) in calls.iter_mut().enumerate() {
                        call["index"] = json!(index);
                        let args = call["function"]["arguments"].as_str().unwrap().to_owned();
                        call["function"]["arguments"] = json!(&args[..3]);
                        tails.push(json!({"index":index,"function":{"arguments":&args[3..]}}));
                    }
                    tail["tool_calls"] = json!(tails);
                }
                frames.push(format!("data: {}\n\n",json!({"choices":[{"index":choice["index"],"delta":choice["message"],"finish_reason":null,"logprobs":choice["logprobs"]}],"usage":{"completion_tokens":999}})));
                endings.push(json!({"choices":[{"index":choice["index"],"delta":tail,"finish_reason":choice["finish_reason"]}]}));
            }
            // Finish in reverse order while the other choice still has open tool JSON.
            for ending in endings.into_iter().rev() {
                frames.push(format!("data: {ending}\n\n"));
            }
            frames.push(format!("data: {}\n\ndata: [DONE]\n\n",json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22},"future":{"retained":true}})));
            frames.concat()
        } else {
            json!({"choices":choices(),"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22},"future":{"retained":true}}).to_string()
        };
        *fixture.backend.chat.lock().await = (200, raw.clone());
        let sink = Sink::default();
        let outcome = fixture
            .driver
            .inferResultMeasured(
                &fixture.context.inference(),
                &[textMessage("user", "choose")],
                &[tool()],
                64,
                &sink,
            )
            .await
            .unwrap();
        assert_eq!(outcome.outputTokens, 12);
        let ModelInferenceResult::Candidates(result) = outcome.result else {
            panic!("candidate result")
        };
        assert_eq!(result.candidates.len(), 2);
        // Two candidate continuations and the provider stream, stored once.
        assert_eq!(fixture.artifacts.0.lock().await.len(), 3);
        assert_eq!(result.candidates[1].index, 1);
        let selected = &result.candidates[1].message;
        assert!(selected.blocks.iter().any(|block| block.kind == "toolCall"));
        for candidate in &result.candidates {
            let payload = fixture
                .driver
                .responses
                .replay(
                    &fixture.context.inference(),
                    &candidate.message,
                    "vllm.chat",
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(payload.continuation["candidateIndex"], candidate.index);
            let stored = fixture.artifacts.0.lock().await;
            let shared = &stored[payload.continuation["stream"]["artifactId"]
                .as_str()
                .unwrap()];
            assert_eq!(
                payload.continuation["stream"]["sha256"],
                armillaryCore::digest(shared)
            );
            let shared: armillaryProtocol::NativeResponsePayload =
                serde_json::from_slice(shared).unwrap();
            assert!(json!(shared).to_string().contains("retained"));
            if streaming {
                // Its own delta, its own ending and the completion marker.
                assert_eq!(payload.events.len(), 3);
                assert_eq!(shared.events.len(), 6);
            } else {
                assert_eq!(shared.response.as_deref(), Some(raw.as_str()));
                assert_ne!(payload.response, shared.response);
            }
        }
        let events = sink.0.lock().await;
        assert!(
            !events
                .iter()
                .any(|(key, _)| key == "model.text" || key == "model.reasoning")
        );
        assert_eq!(events.iter().filter(|(key, _)| key == "usage").count(), 1);
        drop(events);
        fixture
            .driver
            .measure(
                &fixture.context.inference(),
                std::slice::from_ref(selected),
                &[],
                64,
            )
            .await
            .unwrap();
        let requests = fixture.backend.requests.lock().await;
        let messages = requests.last().unwrap()["body"]["messages"].to_string();
        assert!(messages.contains("selected-call"));
        assert!(!messages.contains("unselected text"));
    }
}
#[tokio::test]
async fn aggregateBudgetAndSequenceContextAreCheckedIndependentlyBeforeDispatch() {
    let mut fixture = Fixture::new().await;
    configure(&mut fixture, false);
    fixture.context.snapshot.binding.contextTokens = 48;
    *fixture.backend.render.lock().await = (
        200,
        json!({"token_ids":[1,2,3],"sampling_params":{"max_tokens":32}}),
    );
    let check = fixture
        .driver
        .preflight(&fixture.context.inference(), &[], &[], 64)
        .unwrap();
    assert_eq!(check.outputTokens, 64);
    assert_eq!(check.sequenceOutputTokens, Some(32));
    let measured = fixture
        .driver
        .measure(&fixture.context.inference(), &[], &[], 64)
        .await
        .unwrap();
    assert_eq!(measured.reservedOutputTokens, 64);
    assert_eq!(measured.sequenceOutputTokens, Some(32));
    assert!(measured.fits);
    assert_eq!(measured.remainingInputTokens, 13);
    let previous = fixture.backend.requests.lock().await.len();
    for params in [
        json!({"n":2,"max_tokens":33}),
        json!({"n":33}),
        json!({"n":0}),
        json!({"n":2,"best_of":3}),
        json!({"n":2,"use_beam_search":true}),
    ] {
        fixture.context.snapshot.binding.parameters = params;
        assert!(
            fixture
                .driver
                .inferResultMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    assert_eq!(fixture.backend.requests.lock().await.len(), previous);
    fixture.context.snapshot.binding.parameters = json!({"n":2,"stream":false});
    assert_eq!(
        fixture
            .driver
            .preflight(&fixture.context.inference(), &[], &[], 63)
            .unwrap()
            .outputTokens,
        62
    );
    fixture
        .context
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .profile = "agent".into();
    fixture
        .context
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .candidateSelection = None;
    assert!(
        fixture
            .driver
            .preflight(&fixture.context.inference(), &[], &[], 64)
            .is_err()
    );
}
#[tokio::test]
async fn missingDuplicateUnfinishedAndInvalidCandidatesNeverReturnPartialSuccess() {
    let mut fixture = Fixture::new().await;
    configure(&mut fixture, false);
    let choices = choices();
    for choices in [
        json!([choices[0]]),
        json!([choices[0], choices[0]]),
        json!([choices[0],{"index":2,"message":{"role":"assistant","content":"x"},"finish_reason":"stop"}]),
        json!([choices[0],{"index":0,"message":{"role":"assistant","content":"x"},"finish_reason":null}]),
    ] {
        *fixture.backend.chat.lock().await = (200, json!({"choices":choices}).to_string());
        assert!(
            fixture
                .driver
                .inferResultMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    configure(&mut fixture, true);
    *fixture.backend.chat.lock().await = (
        200,
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"role":"assistant","content":"only one"},"finish_reason":"stop"}]})
        ),
    );
    assert!(
        fixture
            .driver
            .inferResultMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn forcedNamedCallCompletesWithStopInEveryCandidate() {
    for streaming in [false, true] {
        let mut fixture = Fixture::new().await;
        configure(&mut fixture, streaming);
        fixture.context.snapshot.binding.parameters["tool_choice"] =
            json!({"type":"function","function":{"name":"Read"}});
        let call = |index: u64| json!({"id":format!("chatcmpl-tool-{index}"),"type":"function","function":{"name":"Read","arguments":format!("{{\"path\":\"{index}.txt\"}}")}});
        let raw = if streaming {
            let mut frames = vec![];
            for index in [0, 1] {
                let mut fragment = call(index);
                fragment["index"] = json!(0);
                frames.push(format!("data: {}\n\n",json!({"choices":[{"index":index,"delta":{"role":"assistant","tool_calls":[fragment]},"finish_reason":null}]})));
            }
            for index in [1, 0] {
                frames.push(format!(
                    "data: {}\n\n",
                    json!({"choices":[{"index":index,"delta":{},"finish_reason":"stop"}]})
                ));
            }
            frames.push(format!("data: {}\n\ndata: [DONE]\n\n",json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22}})));
            frames.concat()
        } else {
            let choices: Vec<Value> = [0, 1].into_iter().map(|index| json!({"index":index,"message":{"role":"assistant","content":"","tool_calls":[call(index)]},"finish_reason":"stop"})).collect();
            json!({"choices":choices,"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22}}).to_string()
        };
        *fixture.backend.chat.lock().await = (200, raw);
        let outcome = fixture
            .driver
            .inferResultMeasured(
                &fixture.context.inference(),
                &[textMessage("user", "choose")],
                &[tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap();
        let ModelInferenceResult::Candidates(result) = outcome.result else {
            panic!("candidate result")
        };
        assert_eq!(result.candidates.len(), 2);
        for candidate in &result.candidates {
            assert!(
                candidate
                    .message
                    .blocks
                    .iter()
                    .any(|block| block.kind == "toolCall")
            );
        }
    }
}
