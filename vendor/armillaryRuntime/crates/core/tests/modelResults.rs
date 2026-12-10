use armillaryCore::{Control, ModelOutcome, ModelOutput, SessionContext, native, textMessage};
use armillaryProtocol::*;
use serde_json::json;
use std::sync::Arc;

fn context() -> SessionContext {
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    snapshot.binding.recipe = Some(
        serde_json::from_value(
            json!({"version":"1","profile":"candidates","candidateSelection":{"kind":"manual"}}),
        )
        .unwrap(),
    );
    SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: "r".into(),
        workspaceId: "w".into(),
        snapshot,
        control: Arc::new(Control::default()),
    }
}
fn candidate(context: &SessionContext, index: u64) -> ModelCandidate {
    let mut message = textMessage("assistant", format!("candidate {index}"));
    let mut reference: NativeResponseRef = serde_json::from_value(json!({
        "origin":native::origin(&context.inference(),"fixture.native").unwrap(),
        "projectionSha256":native::projectionDigest(&message),"replay":"exact",
        "artifact":{"id":format!("artifact-{index}"),"owner":{"kind":"session","id":"s"},"mediaType":native::MEDIA_TYPE,"size":"2","sha256":"a".repeat(64),"metadata":{}}
    })).unwrap();
    reference.artifact.metadata = native::metadata(&reference);
    message.native = Some(reference);
    ModelCandidate {
        id: format!("candidate-{index}"),
        index,
        message,
    }
}
fn candidates(context: &SessionContext) -> ModelOutcome {
    ModelOutcome {
        result: ModelInferenceResult::Candidates(ModelCandidatesResult {
            kind: "candidates".into(),
            id: "set-1".into(),
            candidates: vec![candidate(context, 0), candidate(context, 1)],
        }),
        outputTokens: 8,
    }
}
#[test]
fn candidateIdentityAndOriginAreCheckedBeforeAnySelection() {
    let context = context();
    candidates(&context)
        .validate(&context.inference(), 64)
        .unwrap();
    for field in ["id", "index", "message"] {
        let mut outcome = candidates(&context);
        let ModelInferenceResult::Candidates(result) = &mut outcome.result else {
            unreachable!()
        };
        match field {
            "id" => result.candidates[1].id = result.candidates[0].id.clone(),
            "index" => result.candidates[1].index = 0,
            _ => result.candidates[1].message.id = result.candidates[0].message.id.clone(),
        }
        assert_eq!(
            outcome.validate(&context.inference(), 64).unwrap_err().code,
            "model.candidateIdentity"
        );
    }
    let mut other = context.clone();
    other.sessionId = "other-session".into();
    assert!(
        candidates(&context)
            .validate(&other.inference(), 64)
            .is_err()
    );
    other = context.clone();
    other.runId = "other-run".into();
    assert!(
        candidates(&context)
            .validate(&other.inference(), 64)
            .is_err()
    );
    let mut missing = candidates(&context);
    let ModelInferenceResult::Candidates(result) = &mut missing.result else {
        unreachable!()
    };
    result.candidates[0].message.native = None;
    assert_eq!(
        missing.validate(&context.inference(), 64).unwrap_err().code,
        "model.candidateOrigin"
    );
}
#[test]
fn extendedResultsNeverImplicitlyBecomeTheFirstMessage() {
    let context = context();
    let outcome = candidates(&context);
    assert_eq!(
        outcome.intoMessage().unwrap_err().code,
        "model.selectionRequired"
    );
    let outcome=ModelOutcome{result:serde_json::from_value(json!({"kind":"operation","origin":native::origin(&context.inference(),"fixture.native").unwrap(),"remoteId":"remote-1","state":"running","cursor":"42"})).unwrap(),outputTokens:0};
    outcome.validate(&context.inference(), 64).unwrap();
    assert_eq!(
        outcome.intoMessage().unwrap_err().code,
        "model.operationPending"
    );
    let mut noPolicy = context.clone();
    noPolicy
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .candidateSelection = None;
    assert_eq!(
        candidates(&noPolicy)
            .validate(&noPolicy.inference(), 64)
            .unwrap_err()
            .code,
        "model.selectionRequired"
    );
    let mut single = context.clone();
    single.snapshot.binding.recipe.as_mut().unwrap().profile = "agent".into();
    assert_eq!(
        candidates(&single)
            .validate(&single.inference(), 64)
            .unwrap_err()
            .code,
        "model.profileUnsupported"
    );
}
#[test]
fn durableReceiptsHaveOneShapeForMessagesAndCandidates() {
    let context = context();
    let outcome = candidates(&context);
    let payload = outcome.receipt();
    let decoded = ModelOutcome::fromReceipt(&payload).unwrap();
    decoded.validate(&context.inference(), 64).unwrap();
    assert_eq!(decoded.receipt(), payload);
    assert_eq!(decoded.messages().len(), 2);
    assert!(
        decoded.validate(&context.inference(), 7).is_err(),
        "all candidates consume one shared allowance"
    );
    let original = ModelOutput {
        message: textMessage("assistant", "single"),
        outputTokens: 3,
    };
    let expected = json!({"result":{"kind":"message","message":original.message},"outputTokens":3});
    let bare = json!({"message":original.message,"outputTokens":3});
    let output: ModelOutcome = original.into();
    assert_eq!(output.receipt(), expected);
    assert_eq!(
        ModelOutcome::fromReceipt(&expected)
            .unwrap()
            .intoMessage()
            .unwrap()
            .message
            .blocks[0]
            .text
            .as_deref(),
        Some("single")
    );
    assert_eq!(
        ModelOutcome::fromReceipt(&bare).unwrap_err().code,
        "gateway.result"
    );
}

fn withSelector() -> SessionContext {
    let mut context = context();
    let mut binding = context.snapshot.binding.clone();
    binding.id = "selector".into();
    binding.recipe =
        Some(serde_json::from_value(json!({"version":"1","profile":"agent"})).unwrap());
    context.snapshot.binding.recipe.as_mut().unwrap().candidateSelection=Some(serde_json::from_value(json!({"kind":"model","binding":{"id":"selector","revision":binding.revision},"prompt":{"id":"judge","revision":1}})).unwrap());
    let source = VersionRef {
        id: context.snapshot.binding.id.clone(),
        revision: context.snapshot.binding.revision,
    };
    let prompt = "Evaluate using the operator's criteria and return a candidateId JSON object.";
    context.snapshot.modelSelectors = Some(std::collections::BTreeMap::from([(
        armillaryCore::gateway::selection::modelKey(&source),
        ModelSelectorSnapshot {
            sourceBinding: source,
            model: ResolvedModel {
                binding,
                instance: context.snapshot.instance.clone(),
            },
            prompt: PromptSnapshot {
                reference: armillaryProtocol::PromptRef {
                    language: None,
                    id: "judge".into(),
                    revision: 1,
                },
                content: prompt.into(),
                sha256: armillaryCore::digest(prompt.as_bytes()),
                variables: Default::default(),
            },
        },
    )]));
    context
}
#[test]
fn selectorContextUsesOnlyFrozenPromptAndModelWithoutToolsOrRunOverrides() {
    use armillaryCore::modelResults::selectors;
    let mut context = withSelector();
    context.modelControls =
        Some(serde_json::from_value(json!({"parameters":{"temperature":0.99}})).unwrap());
    let selected = selectors::context(&context).unwrap();
    assert_eq!(selected.snapshot.binding.id, "selector");
    assert_eq!(selected.snapshot.prompts.len(), 1);
    assert_eq!(selected.snapshot.prompts["system"].reference.id, "judge");
    assert!(selected.snapshot.toolDefinitions.is_empty());
    assert!(selected.snapshot.recipe.permissions.allowedTools.is_empty());
    assert!(selected.snapshot.modelSelectors.is_none());
    assert!(selected.modelControls.is_none());
    assert!(
        selectors::context(&selected).is_err(),
        "selectors cannot recurse"
    );
    let key = context
        .snapshot
        .modelSelectors
        .as_ref()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    context
        .snapshot
        .modelSelectors
        .as_mut()
        .unwrap()
        .get_mut(&key)
        .unwrap()
        .prompt
        .content
        .push_str(" changed");
    assert!(
        selectors::context(&context).is_err(),
        "external prompt hash must match"
    );
}
#[test]
fn selectorAnswerMustNameAnExistingCandidateAndNeverBecomeToolAuthority() {
    use armillaryCore::modelResults::selectors;
    let context = withSelector();
    let ModelInferenceResult::Candidates(result) = candidates(&context).result else {
        unreachable!()
    };
    let input = selectors::input(&[textMessage("user", "task")], &result).unwrap();
    assert_eq!(input.role, "user");
    assert!(input.blocks.iter().all(|block| block.kind == "text"));
    assert!(
        !input.blocks[0]
            .text
            .as_ref()
            .unwrap()
            .contains("fixture.native")
    );
    for text in [
        "candidate-0",
        r#"{"candidateId":"missing"}"#,
        r#"{"candidateId":"candidate-1","tools":["Exec"]}"#,
    ] {
        let output = ModelOutput {
            message: textMessage("assistant", text),
            outputTokens: 1,
        };
        assert!(selectors::selectedId(&output, &result).is_err());
    }
    let output = ModelOutput {
        message: textMessage("assistant", r#"{"candidateId":"candidate-1"}"#),
        outputTokens: 1,
    };
    assert_eq!(
        selectors::selectedId(&output, &result).unwrap(),
        "candidate-1"
    );
}
