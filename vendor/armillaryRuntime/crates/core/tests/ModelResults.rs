use ArmillaryCore::{Control, ModelOutcome, ModelOutput, SessionContext, Native, textMessage};
use ArmillaryProtocol::*;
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
        "origin":Native::origin(&context.inference(),"fixture.native").unwrap(),
        "projectionSha256":Native::projectionDigest(&message),"replay":"exact",
        "artifact":{"id":format!("artifact-{index}"),"owner":{"kind":"session","id":"s"},"mediaType":Native::MEDIA_TYPE,"size":"2","sha256":"a".repeat(64),"metadata":{}}
    })).unwrap();
    reference.artifact.metadata = Native::metadata(&reference);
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
    let outcome=ModelOutcome{result:serde_json::from_value(json!({"kind":"operation","origin":Native::origin(&context.inference(),"fixture.native").unwrap(),"remoteId":"remote-1","state":"running","cursor":"42"})).unwrap(),outputTokens:0};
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
    // Inference is routed: the selector model is reached through its own frozen route.
    let selector = VersionRef {
        id: binding.id.clone(),
        revision: binding.revision,
    };
    let reference =
        json!({"id":context.snapshot.instance.id,"revision":context.snapshot.instance.revision});
    let route: GatewayRouteSnapshot = serde_json::from_value(json!({
        "route":{"id":"select","revision":1,"enabled":true,"aliases":[],"strategy":"priority","policy":{"id":"local","revision":1},
            "requirements":{"capabilities":["chat"],"profiles":[],"continuationFormats":[]},
            "candidates":[{"id":"selector","target":{"kind":"model","reference":selector},"weight":1,"priority":0}]},
        "policy":{"id":"local","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":1000,"maxQueued":16},
        "targets":[{"id":"selector","kind":"model","model":{"binding":binding,"instance":context.snapshot.instance},
            "driverDigest":"a".repeat(64),"instancePolicy":{"id":"selector","revision":1,"instance":reference,"enabled":true}}]
    }))
    .unwrap();
    context.snapshot.gatewayRoutes = Some(std::collections::BTreeMap::from([(
        ArmillaryCore::Gateway::Selection::modelKey(&selector),
        route,
    )]));
    context.snapshot.modelSelectors = Some(std::collections::BTreeMap::from([(
        ArmillaryCore::Gateway::Selection::modelKey(&source),
        ModelSelectorSnapshot {
            sourceBinding: source,
            model: ResolvedModel {
                binding,
                instance: context.snapshot.instance.clone(),
            },
            prompt: PromptSnapshot {
                reference: ArmillaryProtocol::PromptRef {
                    language: None,
                    id: "judge".into(),
                    revision: 1,
                },
                content: prompt.into(),
                sha256: ArmillaryCore::digest(prompt.as_bytes()),
                variables: Default::default(),
            },
        },
    )]));
    context
}
#[test]
fn selectorContextUsesOnlyFrozenPromptAndModelWithoutToolsOrRunOverrides() {
    use ArmillaryCore::ModelResults::Selectors;
    let mut context = withSelector();
    context.modelControls =
        Some(serde_json::from_value(json!({"parameters":{"temperature":0.99}})).unwrap());
    let selected = Selectors::context(&context).unwrap();
    assert_eq!(selected.snapshot.binding.id, "selector");
    assert_eq!(selected.snapshot.prompts.len(), 1);
    assert_eq!(selected.snapshot.prompts["system"].reference.id, "judge");
    assert!(selected.snapshot.toolDefinitions.is_empty());
    assert!(selected.snapshot.recipe.permissions.allowedTools.is_empty());
    assert!(selected.snapshot.modelSelectors.is_none());
    assert!(selected.modelControls.is_none());
    assert!(
        Selectors::context(&selected).is_err(),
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
        Selectors::context(&context).is_err(),
        "external prompt hash must match"
    );
}
#[test]
fn selectorAnswerMustNameAnExistingCandidateAndNeverBecomeToolAuthority() {
    use ArmillaryCore::ModelResults::Selectors;
    let context = withSelector();
    let ModelInferenceResult::Candidates(result) = candidates(&context).result else {
        unreachable!()
    };
    let input = Selectors::input(&[textMessage("user", "task")], &result).unwrap();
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
        assert!(Selectors::selectedId(&output, &result).is_err());
    }
    let output = ModelOutput {
        message: textMessage("assistant", r#"{"candidateId":"candidate-1"}"#),
        outputTokens: 1,
    };
    assert_eq!(
        Selectors::selectedId(&output, &result).unwrap(),
        "candidate-1"
    );
}
