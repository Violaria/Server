use super::*;
impl Fixture {
    async fn AgentSession(&self, Approval: bool) -> SessionView {
        self.Service.Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Agents",0,json!({"Id":"helper","Revision":1,"ModelRoute":{"Id":"brain","Revision":1},"Prompt":{"Mode":"None"},"Tools":["Read"],"Delegates":[],"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).await.unwrap();
        self.Service.Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Recipes",0,json!({"Id":"delegation","Revision":1,"ModelRoute":{"Id":"brain","Revision":1},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":if Approval{vec!["Read"]}else{vec![]}},"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"TimeoutSeconds":60},"Agents":{"Bindings":{"helper":{"Id":"helper","Revision":1}},"MaxAgents":4,"MaxActiveExecutions":2,"MaxDepth":2,"MaxExecutions":8,"MaxInboxMessages":8,"MaxInboxBytes":65536,"MaxTranscriptBytes":131072}})).await.unwrap();
        self.Service
            .Host
            .CreateSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    Anonymous: None,
                    ApprovalMode: None,
                    Worktree: None,
                    Model: None,
                    Controls: None,
                    Recipe: VersionRef {
                        Id: "delegation".into(),
                        Revision: 1,
                    }
                    .into(),
                    WorkspaceId: "a".into(),
                },
            )
            .await
            .unwrap()
    }
}
fn Start(Input: &str) -> Value {
    json!({"Agent":"helper","Input":Input,"Origin":{"Kind":"Host"},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":4,"MaxOutputTokens":512,"MaxTokensPerTurn":128,"TimeoutSeconds":25}})
}
#[tokio::test]
async fn AuthenticatedAgentsReplayWithoutDuplicateWorkAndRejectForeignOwners() {
    let Fixture = Fixture::New(false).await;
    let Parent = Fixture.AgentSession(false).await;
    let Other = Fixture.Session("b").await;
    let Base = format!("/Api/V3/Sessions/{}/Agents", Parent.Id);
    assert_eq!(
        Fixture
            .Client
            .post(format!("{}{Base}", Fixture.Url))
            .json(&Start("Read"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let NoKey = Fixture
        .Request(reqwest::Method::POST, &Base)
        .json(&Start("Read"))
        .send()
        .await
        .unwrap();
    assert_eq!(NoKey.status(), 400);
    let Accepted: Value = Fixture
        .Request(reqwest::Method::POST, &Base)
        .header("Idempotency-Key", "First")
        .json(&Start("Read"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("AgentAcceptance", &Accepted).unwrap();
    let AgentId = Accepted["AgentId"].as_str().unwrap();
    let ExecutionId = Accepted["ExecutionId"].as_str().unwrap();
    let Done = Fixture
        .Service
        .Host
        .WaitAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &Parent.Id,
            AgentId,
            ExecutionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(Done.State, AgentExecutionState::Completed);
    assert!(Done.ResultText.unwrap().contains("private-a-"));
    let Again: Value = Fixture
        .Request(reqwest::Method::POST, &Base)
        .header("Idempotency-Key", "First")
        .json(&Start("Read"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Accepted, Again);
    assert_eq!(Fixture.Model.Requests.lock().await.len(), 2);
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, &Base)
            .header("Idempotency-Key", "First")
            .json(&Start("different"))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    for Tail in [
        format!("/{AgentId}"),
        format!("/{AgentId}/inbox"),
        format!("/{AgentId}/executions/{ExecutionId}"),
        format!("/{AgentId}/executions/{ExecutionId}/activities"),
        format!("/{AgentId}/executions/{ExecutionId}/transcript"),
    ] {
        let Path = format!("/Api/V3/Sessions/{}/Agents{Tail}", Other.Id);
        assert_eq!(
            Fixture
                .Request(reqwest::Method::GET, &Path)
                .send()
                .await
                .unwrap()
                .status(),
            404,
            "{Path}"
        );
    }
    let Inbox = format!("{Base}/{AgentId}/inbox");
    let Body = json!({"Input":"queued after completion"});
    let Message: Value = Fixture
        .Request(reqwest::Method::POST, &Inbox)
        .header("Idempotency-Key", "mail")
        .json(&Body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let Duplicate: Value = Fixture
        .Request(reqwest::Method::POST, &Inbox)
        .header("Idempotency-Key", "mail")
        .json(&Body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Message, Duplicate);
    assert_eq!(
        Fixture
            .Request(reqwest::Method::GET, &format!("{Inbox}?after=-1"))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(Fixture.Model.Requests.lock().await.len(), 2);
    let Stop = format!("{Base}/{AgentId}/stop");
    let First: Value = Fixture
        .Request(reqwest::Method::POST, &Stop)
        .header("Idempotency-Key", "Stop")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let Second: Value = Fixture
        .Request(reqwest::Method::POST, &Stop)
        .header("Idempotency-Key", "Stop")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(First, Second);
    Fixture.Stop().await;
}
#[tokio::test]
async fn AgentApprovalIsScopedToExactSessionAgentExecutionAndCall() {
    let Fixture = Fixture::New(true).await;
    let Parent = Fixture.AgentSession(true).await;
    let Other = Fixture.Session("b").await;
    let Base = format!("/Api/V3/Sessions/{}/Agents", Parent.Id);
    let Accepted: Value = Fixture
        .Request(reqwest::Method::POST, &Base)
        .header("Idempotency-Key", "Approval")
        .json(&Start("Read"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let AgentId = Accepted["AgentId"].as_str().unwrap();
    let ExecutionId = Accepted["ExecutionId"].as_str().unwrap();
    let Approval = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Page = Fixture
                .Service
                .Host
                .AgentActivities(
                    &ArmillaryHost::Caller::LocalOwner,
                    &Parent.Id,
                    AgentId,
                    ExecutionId,
                    0,
                )
                .await
                .unwrap();
            if let Some(Approval) = Page
                .Items
                .into_iter()
                .find_map(|Activity| Activity.Approval)
            {
                break Approval;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Tail = format!(
        "/{AgentId}/executions/{ExecutionId}/approvals/{}",
        Approval.Id
    );
    let Foreign = format!("/Api/V3/Sessions/{}/Agents{Tail}", Other.Id);
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, &Foreign)
            .json(&json!({"Decision":"Approve"}))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let Path = format!("{Base}{Tail}");
    let Response = Fixture
        .Request(reqwest::Method::POST, &Path)
        .json(&json!({"Decision":"Approve"}))
        .send()
        .await
        .unwrap();
    assert!(Response.status().is_success());
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, &Path)
            .json(&json!({"Decision":"Approve"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        Fixture
            .Service
            .Host
            .WaitAgent(
                &ArmillaryHost::Caller::LocalOwner,
                &Parent.Id,
                AgentId,
                ExecutionId,
                5000
            )
            .await
            .unwrap()
            .State,
        AgentExecutionState::Completed
    );
    Fixture.Stop().await;
}
