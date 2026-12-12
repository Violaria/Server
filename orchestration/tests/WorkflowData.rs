use ArmillaryProtocol::*;
use ArmillaryServerPorts::{Control, Result, SessionContext, Workflow::*};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;

struct Idle;
#[async_trait]
impl ReadinessWatch for Idle {
    async fn Changed(&mut self) {
        std::future::pending().await
    }
}
#[derive(Default)]
struct MemoryJournal(Mutex<Vec<Value>>);
#[async_trait]
impl WorkflowJournal for MemoryJournal {
    async fn Steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(vec![])
    }
    async fn Ready(&self) -> Result<bool> {
        Ok(true)
    }
    async fn Watch(&self) -> Result<Box<dyn ReadinessWatch>> {
        Ok(Box::new(Idle))
    }
    async fn Begin(
        &self,
        Path: &str,
        Node: &WorkflowNode,
        Input: &Value,
        _: bool,
    ) -> Result<WorkflowStepRun> {
        self.0.lock().await.push(json!({"Path":Path,"Input":Input}));
        Ok(serde_json::from_value(json!({"NodeId":Node.Id,"StepPath":Path,"Attempt":1,"State":"Running","Input":Input,"StartedAt":"now","UpdatedAt":"now"})).unwrap())
    }
    async fn Finish(&self, _: &str, _: u64, _: &Result<Value>) -> Result<()> {
        Ok(())
    }
    async fn InterruptRunning(&self) -> Result<()> {
        Ok(())
    }
}
fn Context() -> SessionContext {
    SessionContext {
        WorktreeId: None,
        SessionId: "s".into(),
        RunId: "r".into(),
        WorkspaceId: "w".into(),
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        Control: Arc::new(Control::default()),
        Snapshot: serde_json::from_str(include_str!("../../fixtures/agents/session.json")).unwrap(),
    }
}
fn Definition(Kind: &str, Config: Value, Input: Value) -> WorkflowDefinition {
    serde_json::from_value(json!({"Id":"data","Revision":1,"InputSchema":{},"OutputSchema":{},
        "Nodes":[{"Id":"check","Kind":Kind,"Config":Config,"Input":Input,"DependsOn":[],"TimeoutSeconds":10,"MaxAttempts":1}],
        "Output":{"$Step":"check","Pointer":""},"MaxConcurrent":1,"TimeoutSeconds":30})).unwrap()
}
async fn Execute(Definition: &WorkflowDefinition) -> Result<Value> {
    ArmillaryServerOrchestration::Escapement::Escapement
        .Execute(
            &Registry::New(vec![]).unwrap(),
            &Context(),
            "Job",
            Definition,
            &json!({}),
            Arc::new(MemoryJournal::default()),
        )
        .await
}
#[tokio::test]
async fn StateMergeUsesTheSameDefinitionFromRustAndJson() {
    let Literal =
        json!({"Base":{"prior":1,"replace":1},"Patches":[{"replace":2,"a":3},{"a":3,"b":4}]});
    let Document = Definition("MergeState", json!({}), Literal);
    let Registry = Registry::New(vec![]).unwrap();
    let mut Builder = WorkflowBuilder::New(
        VersionRef {
            Id: Document.Id.clone(),
            Revision: Document.Revision,
        },
        Document.InputSchema.clone(),
        Document.OutputSchema.clone(),
        1,
        30,
    );
    Builder.Node(Document.Nodes[0].clone()).unwrap();
    let Built = Builder
        .Finish(WorkflowBuilder::Step("check", "").unwrap(), &Registry)
        .unwrap();
    assert_eq!(Built, Document);
    assert_eq!(
        Execute(&Built).await.unwrap(),
        json!({"prior":1,"replace":2,"a":3,"b":4})
    );
    assert!(WorkflowBuilder::Input("/invalid~x").is_err());
    let Conflict = Definition(
        "MergeState",
        json!({}),
        json!({"Patches":[{"Value":1},{"Value":2}]}),
    );
    assert_eq!(
        Execute(&Conflict).await.unwrap_err().Code,
        "Workflow.StateConflict"
    );
}

fn ConditionalDelivery() -> WorkflowDefinition {
    serde_json::from_str(include_str!(
        "../../fixtures/workflows/conditionalDelivery.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn ConditionalDeliveryPreservesOrderDataAndConditionEdges() {
    let Document = ConditionalDelivery();
    let Registry = Registry::New(vec![]).unwrap();
    let mut Builder = WorkflowBuilder::New(
        VersionRef {
            Id: Document.Id.clone(),
            Revision: 1,
        },
        Document.InputSchema.clone(),
        Document.OutputSchema.clone(),
        2,
        30,
    );
    for mut Node in Document.Nodes.clone() {
        if Node.Id == "deliver" {
            Node.DependsOn = vec!["checkpoint".into()];
            Node.Input = WorkflowBuilder::Step("content", "/Title").unwrap();
            Node.When = Some(WorkflowBuilder::Step("approval", "").unwrap());
        }
        Builder.Node(Node).unwrap();
    }
    let Built = Builder
        .Finish(WorkflowBuilder::Step("deliver", "").unwrap(), &Registry)
        .unwrap();
    assert_eq!(Built, Document);
    let Graph = Registry.Validate(&Built, None).unwrap();
    assert_eq!(
        json!(Graph.Dependencies),
        json!({
            "approval": [], "checkpoint": [], "content": [],
            "deliver": ["approval", "checkpoint", "content"]
        })
    );
    for (Approved, Expected) in [(true, json!("Draft")), (false, Value::Null)] {
        let Input = json!({"Approved":Approved, "Title":"Draft"});
        let Result = ArmillaryServerOrchestration::Escapement::Escapement
            .Execute(
                &Registry,
                &Context(),
                "Job",
                &Built,
                &Input,
                Arc::new(MemoryJournal::default()),
            )
            .await
            .unwrap();
        assert_eq!(Result, Expected);
    }
}

#[test]
fn InvalidMappingLocatesTheNodeAndNestedField() {
    let mut Document = ConditionalDelivery();
    Document.Nodes[0].Input = json!({"a/b~c": [{"$Input": "Invalid"}]});
    let Error = Graph(&Document).err().unwrap();
    assert_eq!(Error.Code, "Workflow.Pointer");
    assert_eq!(Error.Params["Node"], "deliver");
    assert_eq!(Error.Params["Path"], "/Nodes/0/Input/a~1b~0c/0");
    let Value = json!(Document);
    assert_eq!(
        Value.pointer(Error.Params["Path"].as_str().unwrap()),
        Some(&Document.Nodes[0].Input["a/b~c"][0])
    );
}

#[tokio::test]
async fn ReviewResultIsValidatedBeforeBecomingData() {
    let Config = json!({"Schema":{"type":"object","properties":{"Approved":{"type":"boolean"}},"required":["Approved"],"additionalProperties":false}});
    let Accepted = Definition(
        "ValidateResult",
        Config.clone(),
        json!({"Kind":"JsonText","Text":"{\"Approved\":false}"}),
    );
    assert_eq!(Execute(&Accepted).await.unwrap(), json!({"Approved":false}));
    let Invalid = Definition(
        "ValidateResult",
        Config,
        json!({"Kind":"JsonText","Text":"{\"Approved\":\"false\"}"}),
    );
    assert_eq!(
        Execute(&Invalid).await.unwrap_err().Code,
        "Workflow.NodeOutput"
    );
}
#[tokio::test]
async fn AmbiguousJsonIsNeverRepaired() {
    for Text in [
        "{\"Approved\":false,\"Approved\":true}",
        "```json\n{}\n```",
        "{} trailing",
        "{} {}",
        "{\"Value\":",
    ] {
        let Flow = Definition(
            "ValidateResult",
            json!({"Schema":{}}),
            json!({"Kind":"JsonText","Text":Text}),
        );
        assert_eq!(
            Execute(&Flow).await.unwrap_err().Code,
            "Workflow.ResultJson",
            "{Text}"
        );
    }
}
#[tokio::test]
async fn NullIsAValidExplicitResult() {
    let Flow = Definition(
        "ValidateResult",
        json!({"Schema":{"type":"null"}}),
        json!({"Kind":"Value","Value":null}),
    );
    assert_eq!(Execute(&Flow).await.unwrap(), Value::Null);
}
#[tokio::test]
async fn TemplateRequiresExplicitJsonSerialization() {
    let Expression = json!({"Kind":"Template","Arguments":[{"Kind":"Literal","Value":"Review: "},{"Kind":"Json","Arguments":[{"Kind":"Input","Pointer":""}]}]});
    let Flow = Definition(
        "Transform",
        json!({"InputSchema":{},"OutputSchema":{"type":"string"},"Expression":Expression}),
        json!({"Approved":false}),
    );
    assert_eq!(
        Execute(&Flow).await.unwrap(),
        json!("Review: {\"Approved\":false}")
    );
    let Invalid = Definition(
        "Transform",
        json!({"InputSchema":{},"OutputSchema":{},"Expression":{"Kind":"Template","Arguments":[{"Kind":"Literal","Value":false}]}}),
        json!({}),
    );
    assert_eq!(
        Execute(&Invalid).await.unwrap_err().Code,
        "Workflow.Expression"
    );
}
#[tokio::test]
async fn MissingInputAndObjectKeyMismatchFailExplicitly() {
    let Missing = Definition(
        "Transform",
        json!({"InputSchema":{},"OutputSchema":{},"Expression":{"Kind":"Input","Pointer":"/missing"}}),
        json!({}),
    );
    assert_eq!(
        Execute(&Missing).await.unwrap_err().Code,
        "Workflow.Expression"
    );
    let Invalid = Definition(
        "Transform",
        json!({"InputSchema":{},"OutputSchema":{},"Expression":{"Kind":"Object","Keys":["Approved"],"Arguments":[]}}),
        json!({}),
    );
    assert_eq!(
        Execute(&Invalid).await.unwrap_err().Code,
        "Workflow.Expression"
    );
}
#[test]
fn ExpressionDepthAndKnownPortMismatchFailBeforeDispatch() {
    let mut Expression = json!({"Kind":"Literal","Value":true});
    for _ in 0..18 {
        Expression = json!({"Kind":"Not","Arguments":[Expression]});
    }
    let Flow = Definition(
        "Transform",
        json!({"Expression":Expression,"InputSchema":{},"OutputSchema":{}}),
        json!({}),
    );
    assert_eq!(
        Registry::New(vec![])
            .unwrap()
            .Validate(&Flow, None)
            .err()
            .unwrap()
            .Code,
        "Workflow.ExpressionLimit"
    );
    let Mismatch = Definition(
        "Transform",
        json!({"Expression":{"Kind":"Input","Pointer":""},"InputSchema":{"type":"string"},"OutputSchema":{}}),
        json!(42),
    );
    assert_eq!(
        Registry::New(vec![])
            .unwrap()
            .Validate(&Mismatch, None)
            .err()
            .unwrap()
            .Code,
        "Workflow.PortType"
    );
}

#[test]
fn ReadOnlyEffectsDoNotImplicitlyGrantRetryAuthority() {
    let mut Flow = Definition(
        "ValidateResult",
        json!({"Schema":{}}),
        json!({"Kind":"Value","Value":null}),
    );
    Flow.Nodes[0].FailurePolicy = Some(serde_json::from_value(json!({"Mode":"Retry","RetryOn":["Upstream"],"InitialDelayMilliseconds":1,"MaxDelayMilliseconds":10})).unwrap());
    assert_eq!(
        Registry::New(vec![])
            .unwrap()
            .Validate(&Flow, None)
            .err()
            .unwrap()
            .Code,
        "Workflow.RetryPolicy"
    );
}

#[test]
fn LoopPlanningRejectsProductExpansionAndRecursion() {
    let Registry = Registry::New(vec![]).unwrap();
    let Leaf = Definition(
        "ValidateResult",
        json!({"Schema":{}}),
        json!({"Kind":"Value","Value":null}),
    );
    let mut Body = Leaf.clone();
    Body.Id = "body".into();
    let mut Extra = Body.Nodes[0].clone();
    Extra.Id = "extra".into();
    Body.Nodes.push(Extra);
    let mut Root = Definition(
        "Loop",
        json!({"Workflow":"body","MaxIterations":16,"StateSchema":{}}),
        json!(null),
    );
    Root.Id = "root".into();
    let mut Context = Context();
    Context.Snapshot.WorkflowDefinitions =
        Some(std::collections::BTreeMap::from([("body".into(), Body)]));
    assert_eq!(
        Registry.Plan(&Root, &Context.Snapshot).err().unwrap().Code,
        "Workflow.ExpansionLimit"
    );
    Context.Snapshot.WorkflowDefinitions = Some(std::collections::BTreeMap::from([(
        "body".into(),
        Root.clone(),
    )]));
    assert_eq!(
        Registry.Plan(&Root, &Context.Snapshot).err().unwrap().Code,
        "Workflow.Recursion"
    );
}
