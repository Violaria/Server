mod NativeSupport;
use ArmillaryDrivers::ModelDriver;
use ArmillaryProtocol::ModelInferenceResult;
use ArmillaryServerPorts::TextMessage;
use NativeSupport::*;
use serde_json::{Value, json};

fn Configure(Fixture: &mut Fixture, Streaming: bool) {
    let Binding = &mut Fixture.Context.Snapshot.Binding;
    Binding.Recipe.as_mut().unwrap().Profile = "Candidates".into();
    Binding.Recipe.as_mut().unwrap().CandidateSelection =
        Some(serde_json::from_value(json!({"Kind":"Index","Index":1})).unwrap());
    Binding.Parameters = json!({"n":2,"max_tokens":32,"stream":Streaming});
}
fn Choices() -> Vec<Value> {
    vec![
        json!({"index":1,"message":{"role":"assistant","reasoning_content":"reason one","content":"answer one","tool_calls":[{"id":"selected-call","type":"function","function":{"name":"Read","arguments":"{\"path\":\"chosen.txt\"}"}}]},"finish_reason":"tool_calls","logprobs":{"future":true}}),
        json!({"index":0,"message":{"role":"assistant","content":"unselected text"},"finish_reason":"stop"}),
    ]
}
#[tokio::test]
async fn InterleavedNativeCandidatesPreserveCompleteRawDataAndIndividualContinuations() {
    for Streaming in [false, true] {
        let mut Fixture = Fixture::New().await;
        Configure(&mut Fixture, Streaming);
        let Raw = if Streaming {
            let mut Frames = vec![];
            let mut Endings = vec![];
            for mut Choice in Choices() {
                let mut Tail = json!({});
                if let Some(Calls) = Choice["message"]["tool_calls"].as_array_mut() {
                    let mut Tails = vec![];
                    for (Index, Call) in Calls.iter_mut().enumerate() {
                        Call["index"] = json!(Index);
                        let Args = Call["function"]["arguments"].as_str().unwrap().to_owned();
                        Call["function"]["arguments"] = json!(&Args[..3]);
                        Tails.push(json!({"index":Index,"function":{"arguments":&Args[3..]}}));
                    }
                    Tail["tool_calls"] = json!(Tails);
                }
                Frames.push(format!("data: {}\n\n",json!({"choices":[{"index":Choice["index"],"delta":Choice["message"],"finish_reason":null,"logprobs":Choice["logprobs"]}],"usage":{"completion_tokens":999}})));
                Endings.push(json!({"choices":[{"index":Choice["index"],"delta":Tail,"finish_reason":Choice["finish_reason"]}]}));
            }
            // Finish in reverse order while the other choice still has open tool JSON.
            for Ending in Endings.into_iter().rev() {
                Frames.push(format!("data: {Ending}\n\n"));
            }
            Frames.push(format!("data: {}\n\ndata: [DONE]\n\n",json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22},"future":{"retained":true}})));
            Frames.concat()
        } else {
            json!({"choices":Choices(),"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22},"future":{"retained":true}}).to_string()
        };
        *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
        let Recorder = Sink::default();
        let Outcome = Fixture
            .Driver
            .InferResultMeasured(
                &Fixture.Context.Inference(),
                &[TextMessage("User", "choose")],
                &[Tool()],
                64,
                &Recorder,
            )
            .await
            .unwrap();
        assert_eq!(Outcome.OutputTokens, 12);
        let ModelInferenceResult::Candidates(Result) = Outcome.Result else {
            panic!("candidate result")
        };
        assert_eq!(Result.Candidates.len(), 2);
        // Two candidate continuations and the provider stream, stored once.
        assert_eq!(Fixture.Artifacts.0.lock().await.len(), 3);
        assert_eq!(Result.Candidates[1].Index, 1);
        let Selected = &Result.Candidates[1].Message;
        assert!(Selected.Blocks.iter().any(|Block| Block.Kind == "ToolCall"));
        for Candidate in &Result.Candidates {
            let Payload = Fixture
                .Driver
                .Responses
                .Replay(
                    &Fixture.Context.Inference(),
                    &Candidate.Message,
                    "vllm.chat",
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(Payload.Continuation["CandidateIndex"], Candidate.Index);
            let Stored = Fixture.Artifacts.0.lock().await;
            let Shared = &Stored[Payload.Continuation["Stream"]["ArtifactId"]
                .as_str()
                .unwrap()];
            assert_eq!(
                Payload.Continuation["Stream"]["Sha256"],
                ArmillaryServerPorts::Digest(Shared)
            );
            let Shared: ArmillaryProtocol::NativeResponsePayload =
                serde_json::from_slice(Shared).unwrap();
            assert!(json!(Shared).to_string().contains("retained"));
            if Streaming {
                // Its own delta, its own ending and the completion marker.
                assert_eq!(Payload.Events.len(), 3);
                assert_eq!(Shared.Events.len(), 6);
            } else {
                assert_eq!(Shared.Response.as_deref(), Some(Raw.as_str()));
                assert_ne!(Payload.Response, Shared.Response);
            }
        }
        let Events = Recorder.0.lock().await;
        assert!(
            !Events
                .iter()
                .any(|(Key, _)| Key == "Model.Text" || Key == "Model.Reasoning")
        );
        assert_eq!(Events.iter().filter(|(Key, _)| Key == "usage").count(), 1);
        drop(Events);
        Fixture
            .Driver
            .Measure(
                &Fixture.Context.Inference(),
                std::slice::from_ref(Selected),
                &[],
                64,
            )
            .await
            .unwrap();
        let Requests = Fixture.Backend.Requests.lock().await;
        let Messages = Requests.last().unwrap()["body"]["messages"].to_string();
        assert!(Messages.contains("selected-call"));
        assert!(!Messages.contains("unselected text"));
    }
}
#[tokio::test]
async fn AggregateBudgetAndSequenceContextAreCheckedIndependentlyBeforeDispatch() {
    let mut Fixture = Fixture::New().await;
    Configure(&mut Fixture, false);
    Fixture.Context.Snapshot.Binding.ContextTokens = 48;
    *Fixture.Backend.Render.lock().await = (
        200,
        json!({"token_ids":[1,2,3],"sampling_params":{"max_tokens":32}}),
    );
    let Check = Fixture
        .Driver
        .Preflight(&Fixture.Context.Inference(), &[], &[], 64)
        .unwrap();
    assert_eq!(Check.OutputTokens, 64);
    assert_eq!(Check.SequenceOutputTokens, Some(32));
    let Measured = Fixture
        .Driver
        .Measure(&Fixture.Context.Inference(), &[], &[], 64)
        .await
        .unwrap();
    assert_eq!(Measured.ReservedOutputTokens, 64);
    assert_eq!(Measured.SequenceOutputTokens, Some(32));
    assert!(Measured.Fits);
    assert_eq!(Measured.RemainingInputTokens, 13);
    let Previous = Fixture.Backend.Requests.lock().await.len();
    for Params in [
        json!({"n":2,"max_tokens":33}),
        json!({"n":33}),
        json!({"n":0}),
        json!({"n":2,"best_of":3}),
        json!({"n":2,"use_beam_search":true}),
    ] {
        Fixture.Context.Snapshot.Binding.Parameters = Params;
        assert!(
            Fixture
                .Driver
                .InferResultMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), Previous);
    Fixture.Context.Snapshot.Binding.Parameters = json!({"n":2,"stream":false});
    assert_eq!(
        Fixture
            .Driver
            .Preflight(&Fixture.Context.Inference(), &[], &[], 63)
            .unwrap()
            .OutputTokens,
        62
    );
    Fixture
        .Context
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .Profile = "Agent".into();
    Fixture
        .Context
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .CandidateSelection = None;
    assert!(
        Fixture
            .Driver
            .Preflight(&Fixture.Context.Inference(), &[], &[], 64)
            .is_err()
    );
}
#[tokio::test]
async fn MissingDuplicateUnfinishedAndInvalidCandidatesNeverReturnPartialSuccess() {
    let mut Fixture = Fixture::New().await;
    Configure(&mut Fixture, false);
    let Choices = Choices();
    for Choices in [
        json!([Choices[0]]),
        json!([Choices[0], Choices[0]]),
        json!([Choices[0],{"index":2,"message":{"role":"assistant","content":"x"},"finish_reason":"stop"}]),
        json!([Choices[0],{"index":0,"message":{"role":"assistant","content":"x"},"finish_reason":null}]),
    ] {
        *Fixture.Backend.Chat.lock().await = (200, json!({"choices":Choices}).to_string());
        assert!(
            Fixture
                .Driver
                .InferResultMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    Configure(&mut Fixture, true);
    *Fixture.Backend.Chat.lock().await = (
        200,
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"role":"assistant","content":"only one"},"finish_reason":"stop"}]})
        ),
    );
    assert!(
        Fixture
            .Driver
            .InferResultMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn ForcedNamedCallCompletesWithStopInEveryCandidate() {
    for Streaming in [false, true] {
        let mut Fixture = Fixture::New().await;
        Configure(&mut Fixture, Streaming);
        Fixture.Context.Snapshot.Binding.Parameters["tool_choice"] =
            json!({"type":"function","function":{"name":"Read"}});
        let Call = |Index: u64| json!({"id":format!("chatcmpl-tool-{Index}"),"type":"function","function":{"name":"Read","arguments":format!("{{\"path\":\"{Index}.txt\"}}")}});
        let Raw = if Streaming {
            let mut Frames = vec![];
            for Index in [0, 1] {
                let mut Fragment = Call(Index);
                Fragment["index"] = json!(0);
                Frames.push(format!("data: {}\n\n",json!({"choices":[{"index":Index,"delta":{"role":"assistant","tool_calls":[Fragment]},"finish_reason":null}]})));
            }
            for Index in [1, 0] {
                Frames.push(format!(
                    "data: {}\n\n",
                    json!({"choices":[{"index":Index,"delta":{},"finish_reason":"stop"}]})
                ));
            }
            Frames.push(format!("data: {}\n\ndata: [DONE]\n\n",json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22}})));
            Frames.concat()
        } else {
            let Choices: Vec<Value> = [0, 1].into_iter().map(|Index| json!({"index":Index,"message":{"role":"assistant","content":"","tool_calls":[Call(Index)]},"finish_reason":"stop"})).collect();
            json!({"choices":Choices,"usage":{"prompt_tokens":10,"completion_tokens":12,"total_tokens":22}}).to_string()
        };
        *Fixture.Backend.Chat.lock().await = (200, Raw);
        let Outcome = Fixture
            .Driver
            .InferResultMeasured(
                &Fixture.Context.Inference(),
                &[TextMessage("User", "choose")],
                &[Tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap();
        let ModelInferenceResult::Candidates(Result) = Outcome.Result else {
            panic!("candidate result")
        };
        assert_eq!(Result.Candidates.len(), 2);
        for Candidate in &Result.Candidates {
            assert!(
                Candidate
                    .Message
                    .Blocks
                    .iter()
                    .any(|Block| Block.Kind == "ToolCall")
            );
        }
    }
}
