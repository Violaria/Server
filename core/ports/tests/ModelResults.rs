use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Control, ModelOutcome, ModelOutput, Native, SessionContext, TextMessage,
};
use serde_json::json;
use std::sync::Arc;

fn Context() -> SessionContext {
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Snapshot.Binding.Recipe = Some(
        serde_json::from_value(
            json!({"Version":"1","Profile":"Candidates","CandidateSelection":{"Kind":"Manual"}}),
        )
        .unwrap(),
    );
    SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: "r".into(),
        WorkspaceId: "w".into(),
        Snapshot,
        Control: Arc::new(Control::default()),
    }
}
fn Candidate(Context: &SessionContext, Index: u64) -> ModelCandidate {
    let mut Message = TextMessage("Assistant", format!("candidate {Index}"));
    let mut Reference: NativeResponseRef = serde_json::from_value(json!({
        "Origin":Native::Origin(&Context.Inference(),"Fixture.Native").unwrap(),
        "ProjectionSha256":Native::ProjectionDigest(&Message),"Replay":"Exact",
        "Artifact":{"Id":format!("artifact-{Index}"),"Owner":{"Kind":"Session","Id":"s"},"MediaType":Native::ModelResponseMediaType,"Size":"2","Sha256":"a".repeat(64),"Metadata":{}}
    })).unwrap();
    Reference.Artifact.Metadata = Native::Metadata(&Reference);
    Message.Native = Some(Reference);
    ModelCandidate {
        Id: format!("candidate-{Index}"),
        Index,
        Message,
    }
}
fn Candidates(Context: &SessionContext) -> ModelOutcome {
    ModelOutcome {
        Result: ModelInferenceResult::Candidates(ModelCandidatesResult {
            Kind: "Candidates".into(),
            Id: "set-1".into(),
            Candidates: vec![Candidate(Context, 0), Candidate(Context, 1)],
        }),
        OutputTokens: 8,
    }
}
#[test]
fn CandidateIdentityAndOriginAreCheckedBeforeAnySelection() {
    let Context = Context();
    Candidates(&Context)
        .Validate(&Context.Inference(), 64)
        .unwrap();
    for Field in ["id", "Index", "Message"] {
        let mut Outcome = Candidates(&Context);
        let ModelInferenceResult::Candidates(Result) = &mut Outcome.Result else {
            unreachable!()
        };
        match Field {
            "id" => Result.Candidates[1].Id = Result.Candidates[0].Id.clone(),
            "Index" => Result.Candidates[1].Index = 0,
            _ => Result.Candidates[1].Message.Id = Result.Candidates[0].Message.Id.clone(),
        }
        assert_eq!(
            Outcome.Validate(&Context.Inference(), 64).unwrap_err().Code,
            "Model.CandidateIdentity"
        );
    }
    let mut Other = Context.clone();
    Other.SessionId = "other-session".into();
    assert!(
        Candidates(&Context)
            .Validate(&Other.Inference(), 64)
            .is_err()
    );
    Other = Context.clone();
    Other.RunId = "other-run".into();
    assert!(
        Candidates(&Context)
            .Validate(&Other.Inference(), 64)
            .is_err()
    );
    let mut Missing = Candidates(&Context);
    let ModelInferenceResult::Candidates(Result) = &mut Missing.Result else {
        unreachable!()
    };
    Result.Candidates[0].Message.Native = None;
    assert_eq!(
        Missing.Validate(&Context.Inference(), 64).unwrap_err().Code,
        "Model.CandidateOrigin"
    );
}
#[test]
fn ExtendedResultsNeverImplicitlyBecomeTheFirstMessage() {
    let Context = Context();
    let Outcome = Candidates(&Context);
    assert_eq!(
        Outcome.IntoMessage().unwrap_err().Code,
        "Model.SelectionRequired"
    );
    let Outcome=ModelOutcome{Result:serde_json::from_value(json!({"Kind":"Operation","Origin":Native::Origin(&Context.Inference(),"Fixture.Native").unwrap(),"RemoteId":"remote-1","State":"Running","Cursor":"42"})).unwrap(),OutputTokens:0};
    Outcome.Validate(&Context.Inference(), 64).unwrap();
    assert_eq!(
        Outcome.IntoMessage().unwrap_err().Code,
        "Model.OperationPending"
    );
    let mut NoPolicy = Context.clone();
    NoPolicy
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .CandidateSelection = None;
    assert_eq!(
        Candidates(&NoPolicy)
            .Validate(&NoPolicy.Inference(), 64)
            .unwrap_err()
            .Code,
        "Model.SelectionRequired"
    );
    let mut Single = Context.clone();
    Single.Snapshot.Binding.Recipe.as_mut().unwrap().Profile = "Agent".into();
    assert_eq!(
        Candidates(&Single)
            .Validate(&Single.Inference(), 64)
            .unwrap_err()
            .Code,
        "Model.ProfileUnsupported"
    );
}
#[test]
fn DurableReceiptsHaveOneShapeForMessagesAndCandidates() {
    let Context = Context();
    let Outcome = Candidates(&Context);
    let Payload = Outcome.Receipt();
    let Decoded = ModelOutcome::FromReceipt(&Payload).unwrap();
    Decoded.Validate(&Context.Inference(), 64).unwrap();
    assert_eq!(Decoded.Receipt(), Payload);
    assert_eq!(Decoded.Messages().len(), 2);
    assert!(
        Decoded.Validate(&Context.Inference(), 7).is_err(),
        "all candidates consume one shared allowance"
    );
    let Original = ModelOutput {
        Message: TextMessage("Assistant", "single"),
        OutputTokens: 3,
    };
    let Expected = json!({"Result":{"Kind":"Message","Message":Original.Message},"OutputTokens":3});
    let Bare = json!({"Message":Original.Message,"OutputTokens":3});
    let Output: ModelOutcome = Original.into();
    assert_eq!(Output.Receipt(), Expected);
    assert_eq!(
        ModelOutcome::FromReceipt(&Expected)
            .unwrap()
            .IntoMessage()
            .unwrap()
            .Message
            .Blocks[0]
            .Text
            .as_deref(),
        Some("single")
    );
    assert_eq!(
        ModelOutcome::FromReceipt(&Bare).unwrap_err().Code,
        "Gateway.Result"
    );
}

fn WithSelector() -> SessionContext {
    let mut Context = Context();
    let mut Binding = Context.Snapshot.Binding.clone();
    Binding.Id = "selector".into();
    Binding.Recipe =
        Some(serde_json::from_value(json!({"Version":"1","Profile":"Agent"})).unwrap());
    Context.Snapshot.Binding.Recipe.as_mut().unwrap().CandidateSelection=Some(serde_json::from_value(json!({"Kind":"Model","Binding":{"Id":"selector","Revision":Binding.Revision},"Prompt":{"Id":"judge","Revision":1}})).unwrap());
    let Source = VersionRef {
        Id: Context.Snapshot.Binding.Id.clone(),
        Revision: Context.Snapshot.Binding.Revision,
    };
    let Prompt = "Evaluate using the operator's criteria and return a candidateId JSON object.";
    // Inference is routed: the selector model is reached through its own frozen route.
    let Selector = VersionRef {
        Id: Binding.Id.clone(),
        Revision: Binding.Revision,
    };
    let Reference =
        json!({"Id":Context.Snapshot.Instance.Id,"Revision":Context.Snapshot.Instance.Revision});
    let Route: GatewayRouteSnapshot = serde_json::from_value(json!({
        "Route":{"Id":"Select","Revision":1,"Enabled":true,"Aliases":[],"Strategy":"Priority","Policy":{"Id":"local"},
            "Requirements":{"Capabilities":["Chat"],"Profiles":[],"ContinuationFormats":[]},
            "Candidates":[{"Id":"selector","Target":{"Kind":"Model","Reference":Selector},"Weight":1,"Priority":0}]},
        "Policy":{"Id":"local","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":1000,"MaxQueued":16},
        "Targets":[{"Id":"selector","Kind":"Model","Model":{"Binding":Binding,"Instance":Context.Snapshot.Instance},
            "DriverDigest":"a".repeat(64),"InstancePolicy":{"Id":"selector","Revision":1,"Instance":Reference,"Enabled":true}}]
    }))
    .unwrap();
    Context.Snapshot.GatewayRoutes = Some(std::collections::BTreeMap::from([(
        ArmillaryServerPorts::Gateway::Selection::ModelKey(&Selector),
        Route,
    )]));
    Context.Snapshot.ModelSelectors = Some(std::collections::BTreeMap::from([(
        ArmillaryServerPorts::Gateway::Selection::ModelKey(&Source),
        ModelSelectorSnapshot {
            SourceBinding: Source,
            Model: ResolvedModel {
                Binding,
                Instance: Context.Snapshot.Instance.clone(),
            },
            Prompt: PromptSnapshot {
                Reference: Some(ArmillaryProtocol::PromptVersionRef {
                    Language: None,
                    Id: "judge".into(),
                    Revision: 1,
                }),
                Parts: None,
                Content: Prompt.into(),
                Sha256: ArmillaryServerPorts::Digest(Prompt.as_bytes()),
                Variables: Default::default(),
            },
        },
    )]));
    Context
}
#[test]
fn SelectorContextUsesOnlyFrozenPromptAndModelWithoutToolsOrRunOverrides() {
    use ArmillaryServerPorts::ModelResults::Selectors;
    let mut Context = WithSelector();
    Context.ModelControls =
        Some(serde_json::from_value(json!({"Parameters":{"temperature":0.99}})).unwrap());
    let Selected = Selectors::Context(&Context).unwrap();
    assert_eq!(Selected.Snapshot.Binding.Id, "selector");
    assert_eq!(Selected.Snapshot.Prompts.len(), 1);
    assert_eq!(
        Selected.Snapshot.Prompts["System"]
            .Reference
            .as_ref()
            .unwrap()
            .Id,
        "judge"
    );
    assert!(Selected.Snapshot.ToolDefinitions.is_empty());
    assert!(Selected.Snapshot.Recipe.Permissions.AllowedTools.is_empty());
    assert!(Selected.Snapshot.ModelSelectors.is_none());
    assert!(Selected.ModelControls.is_none());
    assert!(
        Selectors::Context(&Selected).is_err(),
        "selectors cannot recurse"
    );
    let Key = Context
        .Snapshot
        .ModelSelectors
        .as_ref()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    Context
        .Snapshot
        .ModelSelectors
        .as_mut()
        .unwrap()
        .get_mut(&Key)
        .unwrap()
        .Prompt
        .Content
        .push_str(" changed");
    assert!(
        Selectors::Context(&Context).is_err(),
        "external prompt hash must match"
    );
}
#[test]
fn SelectorAnswerMustNameAnExistingCandidateAndNeverBecomeToolAuthority() {
    use ArmillaryServerPorts::ModelResults::Selectors;
    let Context = WithSelector();
    let ModelInferenceResult::Candidates(Result) = Candidates(&Context).Result else {
        unreachable!()
    };
    let Input = Selectors::Input(&[TextMessage("User", "task")], &Result).unwrap();
    assert_eq!(Input.Role, "User");
    assert!(Input.Blocks.iter().all(|Block| Block.Kind == "Text"));
    assert!(
        !Input.Blocks[0]
            .Text
            .as_ref()
            .unwrap()
            .contains("Fixture.Native")
    );
    for Text in [
        "candidate-0",
        r#"{"CandidateId":"missing"}"#,
        r#"{"CandidateId":"candidate-1","Tools":["Exec"]}"#,
    ] {
        let Output = ModelOutput {
            Message: TextMessage("Assistant", Text),
            OutputTokens: 1,
        };
        assert!(Selectors::SelectedId(&Output, &Result).is_err());
    }
    let Output = ModelOutput {
        Message: TextMessage("Assistant", r#"{"CandidateId":"candidate-1"}"#),
        OutputTokens: 1,
    };
    assert_eq!(
        Selectors::SelectedId(&Output, &Result).unwrap(),
        "candidate-1"
    );
}
