use armillaryCore::{Control, Result, SessionContext, workflow::*};
use armillaryProtocol::*;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;

struct Idle;
#[async_trait]
impl ReadinessWatch for Idle {
    async fn changed(&mut self) {
        std::future::pending().await
    }
}
#[derive(Default)]
struct MemoryJournal(Mutex<Vec<Value>>);
#[async_trait]
impl WorkflowJournal for MemoryJournal {
    async fn steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(vec![])
    }
    async fn ready(&self) -> Result<bool> {
        Ok(true)
    }
    async fn watch(&self) -> Result<Box<dyn ReadinessWatch>> {
        Ok(Box::new(Idle))
    }
    async fn begin(
        &self,
        path: &str,
        node: &WorkflowNode,
        input: &Value,
        _: bool,
    ) -> Result<WorkflowStepRun> {
        self.0.lock().await.push(json!({"path":path,"input":input}));
        Ok(serde_json::from_value(json!({"nodeId":node.id,"stepPath":path,"attempt":1,"state":"running","input":input,"startedAt":"now","updatedAt":"now"})).unwrap())
    }
    async fn finish(&self, _: &str, _: u64, _: &Result<Value>) -> Result<()> {
        Ok(())
    }
    async fn interruptRunning(&self) -> Result<()> {
        Ok(())
    }
}
fn context() -> SessionContext {
    SessionContext {
        worktreeId: None,
        sessionId: "s".into(),
        runId: "r".into(),
        workspaceId: "w".into(),
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        control: Arc::new(Control::default()),
        snapshot: serde_json::from_str(include_str!("../../../fixtures/agents/session.json"))
            .unwrap(),
    }
}
fn definition(kind: &str, config: Value, input: Value) -> WorkflowDefinition {
    serde_json::from_value(json!({"id":"data","revision":1,"inputSchema":{},"outputSchema":{},
        "nodes":[{"id":"check","kind":kind,"config":config,"input":input,"dependsOn":[],"timeoutSeconds":10,"maxAttempts":1}],
        "output":{"$step":"check","pointer":""},"maxConcurrent":1,"timeoutSeconds":30})).unwrap()
}
async fn execute(definition: &WorkflowDefinition) -> Result<Value> {
    Registry::new(vec![])
        .unwrap()
        .execute(
            &context(),
            "job",
            definition,
            &json!({}),
            Arc::new(MemoryJournal::default()),
        )
        .await
}
#[tokio::test]
async fn stateMergeUsesTheSameDefinitionFromRustAndJson() {
    let literal =
        json!({"base":{"prior":1,"replace":1},"patches":[{"replace":2,"a":3},{"a":3,"b":4}]});
    let document = definition("mergeState", json!({}), literal);
    let registry = Registry::new(vec![]).unwrap();
    let mut builder = WorkflowBuilder::new(
        VersionRef {
            id: document.id.clone(),
            revision: document.revision,
        },
        document.inputSchema.clone(),
        document.outputSchema.clone(),
        1,
        30,
    );
    builder.node(document.nodes[0].clone()).unwrap();
    let built = builder
        .finish(WorkflowBuilder::step("check", "").unwrap(), &registry)
        .unwrap();
    assert_eq!(built, document);
    assert_eq!(
        execute(&built).await.unwrap(),
        json!({"prior":1,"replace":2,"a":3,"b":4})
    );
    assert!(WorkflowBuilder::input("/invalid~x").is_err());
    let conflict = definition(
        "mergeState",
        json!({}),
        json!({"patches":[{"value":1},{"value":2}]}),
    );
    assert_eq!(
        execute(&conflict).await.unwrap_err().code,
        "workflow.stateConflict"
    );
}

fn conditionalDelivery() -> WorkflowDefinition {
    serde_json::from_str(include_str!(
        "../../../fixtures/workflows/conditionalDelivery.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn conditionalDeliveryPreservesOrderDataAndConditionEdges() {
    let document = conditionalDelivery();
    let registry = Registry::new(vec![]).unwrap();
    let mut builder = WorkflowBuilder::new(
        VersionRef {
            id: document.id.clone(),
            revision: 1,
        },
        document.inputSchema.clone(),
        document.outputSchema.clone(),
        2,
        30,
    );
    for mut node in document.nodes.clone() {
        if node.id == "deliver" {
            node.dependsOn = vec!["checkpoint".into()];
            node.input = WorkflowBuilder::step("content", "/title").unwrap();
            node.when = Some(WorkflowBuilder::step("approval", "").unwrap());
        }
        builder.node(node).unwrap();
    }
    let built = builder
        .finish(WorkflowBuilder::step("deliver", "").unwrap(), &registry)
        .unwrap();
    assert_eq!(built, document);
    let graph = registry.validate(&built, None).unwrap();
    assert_eq!(
        json!(graph.dependencies),
        json!({
            "approval": [], "checkpoint": [], "content": [],
            "deliver": ["approval", "checkpoint", "content"]
        })
    );
    for (approved, expected) in [(true, json!("Draft")), (false, Value::Null)] {
        let input = json!({"approved":approved, "title":"Draft"});
        let result = registry
            .execute(
                &context(),
                "job",
                &built,
                &input,
                Arc::new(MemoryJournal::default()),
            )
            .await
            .unwrap();
        assert_eq!(result, expected);
    }
}

#[test]
fn invalidMappingLocatesTheNodeAndNestedField() {
    let mut document = conditionalDelivery();
    document.nodes[0].input = json!({"a/b~c": [{"$input": "invalid"}]});
    let error = graph(&document).err().unwrap();
    assert_eq!(error.code, "workflow.pointer");
    assert_eq!(error.params["node"], "deliver");
    assert_eq!(error.params["path"], "/nodes/0/input/a~1b~0c/0");
    let value = json!(document);
    assert_eq!(
        value.pointer(error.params["path"].as_str().unwrap()),
        Some(&document.nodes[0].input["a/b~c"][0])
    );
}

#[tokio::test]
async fn reviewResultIsValidatedBeforeBecomingData() {
    let config = json!({"schema":{"type":"object","properties":{"approved":{"type":"boolean"}},"required":["approved"],"additionalProperties":false}});
    let accepted = definition(
        "validateResult",
        config.clone(),
        json!({"kind":"jsonText","text":"{\"approved\":false}"}),
    );
    assert_eq!(execute(&accepted).await.unwrap(), json!({"approved":false}));
    let invalid = definition(
        "validateResult",
        config,
        json!({"kind":"jsonText","text":"{\"approved\":\"false\"}"}),
    );
    assert_eq!(
        execute(&invalid).await.unwrap_err().code,
        "workflow.nodeOutput"
    );
}
#[tokio::test]
async fn ambiguousJsonIsNeverRepaired() {
    for text in [
        "{\"approved\":false,\"approved\":true}",
        "```json\n{}\n```",
        "{} trailing",
        "{} {}",
        "{\"value\":",
    ] {
        let flow = definition(
            "validateResult",
            json!({"schema":{}}),
            json!({"kind":"jsonText","text":text}),
        );
        assert_eq!(
            execute(&flow).await.unwrap_err().code,
            "workflow.resultJson",
            "{text}"
        );
    }
}
#[tokio::test]
async fn nullIsAValidExplicitResult() {
    let flow = definition(
        "validateResult",
        json!({"schema":{"type":"null"}}),
        json!({"kind":"value","value":null}),
    );
    assert_eq!(execute(&flow).await.unwrap(), Value::Null);
}
#[tokio::test]
async fn templateRequiresExplicitJsonSerialization() {
    let expression = json!({"kind":"template","arguments":[{"kind":"literal","value":"Review: "},{"kind":"json","arguments":[{"kind":"input","pointer":""}]}]});
    let flow = definition(
        "transform",
        json!({"inputSchema":{},"outputSchema":{"type":"string"},"expression":expression}),
        json!({"approved":false}),
    );
    assert_eq!(
        execute(&flow).await.unwrap(),
        json!("Review: {\"approved\":false}")
    );
    let invalid = definition(
        "transform",
        json!({"inputSchema":{},"outputSchema":{},"expression":{"kind":"template","arguments":[{"kind":"literal","value":false}]}}),
        json!({}),
    );
    assert_eq!(
        execute(&invalid).await.unwrap_err().code,
        "workflow.expression"
    );
}
#[tokio::test]
async fn missingInputAndObjectKeyMismatchFailExplicitly() {
    let missing = definition(
        "transform",
        json!({"inputSchema":{},"outputSchema":{},"expression":{"kind":"input","pointer":"/missing"}}),
        json!({}),
    );
    assert_eq!(
        execute(&missing).await.unwrap_err().code,
        "workflow.expression"
    );
    let invalid = definition(
        "transform",
        json!({"inputSchema":{},"outputSchema":{},"expression":{"kind":"object","keys":["approved"],"arguments":[]}}),
        json!({}),
    );
    assert_eq!(
        execute(&invalid).await.unwrap_err().code,
        "workflow.expression"
    );
}
#[test]
fn expressionDepthAndKnownPortMismatchFailBeforeDispatch() {
    let mut expression = json!({"kind":"literal","value":true});
    for _ in 0..18 {
        expression = json!({"kind":"not","arguments":[expression]});
    }
    let flow = definition(
        "transform",
        json!({"expression":expression,"inputSchema":{},"outputSchema":{}}),
        json!({}),
    );
    assert_eq!(
        Registry::new(vec![])
            .unwrap()
            .validate(&flow, None)
            .err()
            .unwrap()
            .code,
        "workflow.expressionLimit"
    );
    let mismatch = definition(
        "transform",
        json!({"expression":{"kind":"input","pointer":""},"inputSchema":{"type":"string"},"outputSchema":{}}),
        json!(42),
    );
    assert_eq!(
        Registry::new(vec![])
            .unwrap()
            .validate(&mismatch, None)
            .err()
            .unwrap()
            .code,
        "workflow.portType"
    );
}

#[test]
fn readOnlyEffectsDoNotImplicitlyGrantRetryAuthority() {
    let mut flow = definition(
        "validateResult",
        json!({"schema":{}}),
        json!({"kind":"value","value":null}),
    );
    flow.nodes[0].failurePolicy = Some(serde_json::from_value(json!({"mode":"retry","retryOn":["upstream"],"initialDelayMilliseconds":1,"maxDelayMilliseconds":10})).unwrap());
    assert_eq!(
        Registry::new(vec![])
            .unwrap()
            .validate(&flow, None)
            .err()
            .unwrap()
            .code,
        "workflow.retryPolicy"
    );
}

#[test]
fn loopPlanningRejectsProductExpansionAndRecursion() {
    let registry = Registry::new(vec![]).unwrap();
    let leaf = definition(
        "validateResult",
        json!({"schema":{}}),
        json!({"kind":"value","value":null}),
    );
    let mut body = leaf.clone();
    body.id = "body".into();
    let mut extra = body.nodes[0].clone();
    extra.id = "extra".into();
    body.nodes.push(extra);
    let mut root = definition(
        "loop",
        json!({"workflow":"body","maxIterations":16,"stateSchema":{}}),
        json!(null),
    );
    root.id = "root".into();
    let mut context = context();
    context.snapshot.workflowDefinitions =
        Some(std::collections::BTreeMap::from([("body".into(), body)]));
    assert_eq!(
        registry.plan(&root, &context.snapshot).err().unwrap().code,
        "workflow.expansionLimit"
    );
    context.snapshot.workflowDefinitions = Some(std::collections::BTreeMap::from([(
        "body".into(),
        root.clone(),
    )]));
    assert_eq!(
        registry.plan(&root, &context.snapshot).err().unwrap().code,
        "workflow.recursion"
    );
}
