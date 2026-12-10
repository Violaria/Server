use super::*;
impl Fixture {
    async fn agentSession(&self, approval: bool) -> SessionView {
        self.service.host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "agents",0,json!({"id":"helper","revision":1,"modelRoute":{"id":"brain","revision":1},"prompt":{"mode":"none"},"tools":["Read"],"delegates":[],"budget":{"maxTurns":4,"maxOutputTokens":1024,"maxTokensPerTurn":128,"timeoutSeconds":30}})).await.unwrap();
        self.service.host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"delegation","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":if approval{vec!["Read"]}else{vec![]}},"budget":{"maxTurns":8,"maxOutputTokens":4096,"timeoutSeconds":60},"agents":{"bindings":{"helper":{"id":"helper","revision":1}},"maxAgents":4,"maxActiveExecutions":2,"maxDepth":2,"maxExecutions":8,"maxInboxMessages":8,"maxInboxBytes":65536,"maxTranscriptBytes":131072}})).await.unwrap();
        self.service
            .host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    anonymous: None,
                    approvalMode: None,
                    worktree: None,
                    model: None,
                    controls: None,
                    recipe: VersionRef {
                        id: "delegation".into(),
                        revision: 1,
                    }
                    .into(),
                    workspaceId: "a".into(),
                },
            )
            .await
            .unwrap()
    }
}
fn start(input: &str) -> Value {
    json!({"agent":"helper","input":input,"origin":{"kind":"host"},"contextMode":"empty","mode":"background","budget":{"maxTurns":4,"maxOutputTokens":512,"maxTokensPerTurn":128,"timeoutSeconds":25}})
}
#[tokio::test]
async fn authenticatedAgentsReplayWithoutDuplicateWorkAndRejectForeignOwners() {
    let fixture = Fixture::new(false).await;
    let parent = fixture.agentSession(false).await;
    let other = fixture.session("b").await;
    let base = format!("/api/v2/sessions/{}/agents", parent.id);
    assert_eq!(
        fixture
            .client
            .post(format!("{}{base}", fixture.url))
            .json(&start("read"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let noKey = fixture
        .request(reqwest::Method::POST, &base)
        .json(&start("read"))
        .send()
        .await
        .unwrap();
    assert_eq!(noKey.status(), 400);
    let accepted: Value = fixture
        .request(reqwest::Method::POST, &base)
        .header("Idempotency-Key", "first")
        .json(&start("read"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("AgentAcceptance", &accepted).unwrap();
    let agentId = accepted["agentId"].as_str().unwrap();
    let executionId = accepted["executionId"].as_str().unwrap();
    let done = fixture
        .service
        .host
        .waitAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &parent.id,
            agentId,
            executionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(done.state, AgentExecutionState::Completed);
    assert!(done.resultText.unwrap().contains("private-a-"));
    let again: Value = fixture
        .request(reqwest::Method::POST, &base)
        .header("Idempotency-Key", "first")
        .json(&start("read"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(accepted, again);
    assert_eq!(fixture.model.requests.lock().await.len(), 2);
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, &base)
            .header("Idempotency-Key", "first")
            .json(&start("different"))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    for tail in [
        format!("/{agentId}"),
        format!("/{agentId}/inbox"),
        format!("/{agentId}/executions/{executionId}"),
        format!("/{agentId}/executions/{executionId}/activities"),
        format!("/{agentId}/executions/{executionId}/transcript"),
    ] {
        let path = format!("/api/v2/sessions/{}/agents{tail}", other.id);
        assert_eq!(
            fixture
                .request(reqwest::Method::GET, &path)
                .send()
                .await
                .unwrap()
                .status(),
            404,
            "{path}"
        );
    }
    let inbox = format!("{base}/{agentId}/inbox");
    let body = json!({"input":"queued after completion"});
    let message: Value = fixture
        .request(reqwest::Method::POST, &inbox)
        .header("Idempotency-Key", "mail")
        .json(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let duplicate: Value = fixture
        .request(reqwest::Method::POST, &inbox)
        .header("Idempotency-Key", "mail")
        .json(&body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(message, duplicate);
    assert_eq!(
        fixture
            .request(reqwest::Method::GET, &format!("{inbox}?after=-1"))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(fixture.model.requests.lock().await.len(), 2);
    let stop = format!("{base}/{agentId}/stop");
    let first: Value = fixture
        .request(reqwest::Method::POST, &stop)
        .header("Idempotency-Key", "stop")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let second: Value = fixture
        .request(reqwest::Method::POST, &stop)
        .header("Idempotency-Key", "stop")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first, second);
    fixture.stop().await;
}
#[tokio::test]
async fn agentApprovalIsScopedToExactSessionAgentExecutionAndCall() {
    let fixture = Fixture::new(true).await;
    let parent = fixture.agentSession(true).await;
    let other = fixture.session("b").await;
    let base = format!("/api/v2/sessions/{}/agents", parent.id);
    let accepted: Value = fixture
        .request(reqwest::Method::POST, &base)
        .header("Idempotency-Key", "approval")
        .json(&start("read"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let agentId = accepted["agentId"].as_str().unwrap();
    let executionId = accepted["executionId"].as_str().unwrap();
    let approval = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = fixture
                .service
                .host
                .agentActivities(
                    &ArmillaryHost::Caller::LocalOwner,
                    &parent.id,
                    agentId,
                    executionId,
                    0,
                )
                .await
                .unwrap();
            if let Some(approval) = page
                .items
                .into_iter()
                .find_map(|activity| activity.approval)
            {
                break approval;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let tail = format!(
        "/{agentId}/executions/{executionId}/approvals/{}",
        approval.id
    );
    let foreign = format!("/api/v2/sessions/{}/agents{tail}", other.id);
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, &foreign)
            .json(&json!({"decision":"approve"}))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let path = format!("{base}{tail}");
    let response = fixture
        .request(reqwest::Method::POST, &path)
        .json(&json!({"decision":"approve"}))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, &path)
            .json(&json!({"decision":"approve"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        fixture
            .service
            .host
            .waitAgent(
                &ArmillaryHost::Caller::LocalOwner,
                &parent.id,
                agentId,
                executionId,
                5000
            )
            .await
            .unwrap()
            .state,
        AgentExecutionState::Completed
    );
    fixture.stop().await;
}
