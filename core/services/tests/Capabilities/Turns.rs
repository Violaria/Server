use super::*;

/// A binding whose embedding request waits for `Backend::Held`, on an
/// instance outside the chat model's resource group, and a Recipe
/// that grants `Sleep` and `GetJob` beside the capability tools.
async fn HeldSession(Fixture: &Fixture) -> SessionContext {
    let Host = &Fixture.Host;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "CapabilityBindings",0,json!({"Id":"Held","Revision":1,"Capability":{"Id":"Text.Embedding"},"Instance":{"Id":"b"},"Model":"model-held","Parameters":{},"TimeoutSeconds":30,"MaxOutputBytes":4096})).await.unwrap();
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["CapabilityBindings"]["held"] = json!({"Id":"Held"});
    Recipe["Permissions"]["AllowedTools"] =
        json!(["CallCapability", "StartJob", "GetJob", "CancelJob", "Sleep"]);
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        1,
        Recipe,
    )
    .await
    .unwrap();
    Fixture.SessionAt(2).await
}

async fn StartTool(
    Fixture: &Fixture,
    Session: &SessionContext,
    Tool: &str,
    Arguments: Value,
) -> String {
    Fixture
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.SessionId,
            &Id(),
            RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: json!({"Tool":Tool,"Arguments":Arguments}).to_string(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap()
        .Id
}

async fn Messages(Fixture: &Fixture, Session: &SessionContext) -> Vec<Value> {
    Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session.SessionId)
        .await
        .unwrap()["Messages"]
        .as_array()
        .unwrap()
        .clone()
}

/// Approves what the Run asks for until it ends.
async fn Settle(Fixture: &Fixture, Session: &SessionContext, Run: &str) {
    let Deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let Snapshot = Fixture
            .Host
            .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session.SessionId)
            .await
            .unwrap();
        for Approval in Snapshot["Approvals"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|Approval| Approval["Status"] == "Pending")
        {
            Fixture
                .Host
                .DecidePreparedApproval(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    Approval["Id"].as_str().unwrap(),
                    "Approve",
                    Approval["Preview"]["Digest"].as_str(),
                )
                .await
                .unwrap();
        }
        let Shared = Fixture
            .Host
            .Run(&ArmillaryServerCore::Caller::LocalOwner, Run)
            .await
            .unwrap()
            .State;
        if Shared == RunState::Completed {
            return;
        }
        assert!(!matches!(Shared, RunState::Failed | RunState::Interrupted));
        assert!(tokio::time::Instant::now() < Deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until the Session's conversation holds a call of `tool`.
async fn Called(Fixture: &Fixture, Session: &SessionContext, Tool: &str) {
    let Deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !Messages(Fixture, Session)
        .await
        .iter()
        .flat_map(|Message| Message["Blocks"].as_array().unwrap().clone())
        .any(|Block| Block["ToolCall"]["Name"] == Tool)
    {
        assert!(tokio::time::Instant::now() < Deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn Result(Messages: &[Value], Tool: &str) -> Value {
    Messages
        .iter()
        .flat_map(|Message| Message["Blocks"].as_array().unwrap())
        .find(|Block| Block["ToolResult"]["Name"] == Tool)
        .unwrap()["ToolResult"]
        .clone()
}

/// Starts a held capability Job in a Run that then ends, and returns its ID.
async fn HeldJob(Fixture: &Fixture, Session: &SessionContext) -> String {
    let Run = StartTool(
        Fixture,
        Session,
        "StartJob",
        json!({"Kind":"Capability","Input":{"Binding":"held","Input":{"Texts":["Held"]}}}),
    )
    .await;
    Settle(Fixture, Session, &Run).await;
    let Job = Result(&Messages(Fixture, Session).await, "StartJob")["Content"]["JobId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        Fixture
            .Host
            .Job(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session.SessionId,
                &Job
            )
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Running
    );
    Job
}

#[tokio::test]
async fn SleepWakesWhenAJobOfItsSessionFinishes() {
    let Fixture = Fixture::New().await;
    let Session = HeldSession(&Fixture).await;
    let Job = HeldJob(&Fixture, &Session).await;
    let Begun = tokio::time::Instant::now();
    let Run = StartTool(&Fixture, &Session, "Sleep", json!({"Seconds":60})).await;
    Called(&Fixture, &Session, "Sleep").await;
    Fixture.Backend.Held.notify_one();
    Settle(&Fixture, &Session, &Run).await;
    assert!(Begun.elapsed() < Duration::from_secs(30));
    let Messages = Messages(&Fixture, &Session).await;
    let Woken = Result(&Messages, "Sleep");
    assert_eq!(Woken["Content"]["Reason"], "Job");
    assert_eq!(Woken["Content"]["JobIds"], json!([Job]));
    // The notice follows the tool round, once.
    let Notices: Vec<_> = Messages
        .iter()
        .filter(|Message| Message["Id"] == format!("jobResult:{Job}"))
        .collect();
    assert_eq!(Notices.len(), 1);
    assert_eq!(Notices[0]["Source"]["Kind"], "JobNotice");
    assert_eq!(Notices[0]["Source"]["TaskId"], Job);
    let Body: Value =
        serde_json::from_str(Notices[0]["Blocks"][0]["Text"].as_str().unwrap()).unwrap();
    assert_eq!(Body["State"], "Completed");
    assert_eq!(Body["Kind"], "Capability");
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn GetJobWaitsForTheJobToFinish() {
    let Fixture = Fixture::New().await;
    let Session = HeldSession(&Fixture).await;
    let Job = HeldJob(&Fixture, &Session).await;
    let Begun = tokio::time::Instant::now();
    let Run = StartTool(
        &Fixture,
        &Session,
        "GetJob",
        json!({"JobId":Job,"WaitMs":30000}),
    )
    .await;
    Called(&Fixture, &Session, "GetJob").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    Fixture.Backend.Held.notify_one();
    Settle(&Fixture, &Session, &Run).await;
    assert!(Begun.elapsed() < Duration::from_secs(25));
    let Observed = Result(&Messages(&Fixture, &Session).await, "GetJob");
    assert_eq!(Observed["IsError"], false);
    assert_eq!(Observed["Content"]["Summary"]["State"], "Completed");
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ASummaryRouteMustHoldTheSummaryAndItsPrompt() {
    let Fixture = Fixture::New().await;
    let Host = &Fixture.Host;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":"small","Revision":1,"Instance":{"Id":"Chat"},"ProviderModel":"small","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
    crate::ModelRoutes::Single(&Host.Store, "small", 1).await;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Prompts",0,json!({"Id":"Summary","Revision":1,"Content":"Summarize the earlier conversation.","Variables":[]})).await.unwrap();
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["Prompts"]["Compact"] = json!({"Mode":"Reference","Reference":{"Id":"Summary"}});
    Recipe["Compaction"] =
        json!({"KeepRecentRounds":1,"MaxSummaryTokens":16384,"SummaryRoute":{"Id":"small"}});
    let Refused = Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe.clone(),
        )
        .await
        .unwrap_err();
    assert_eq!(Refused.Code, "Compaction.SummaryWindow");
    assert_eq!(Refused.Params["Route"], "small");
    assert_eq!(Refused.Params["Binding"], "small");
    // The window must also hold the prompt.
    Recipe["Compaction"]["MaxSummaryTokens"] = json!(8192);
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe.clone()
        )
        .await
        .unwrap_err()
        .Code,
        "Compaction.SummaryWindow"
    );
    // A chunked summary splits its source and is not held to one window.
    let mut Chunked = Recipe.clone();
    Chunked["Compaction"]["MaxSummaryTokens"] = json!(16384);
    Chunked["Compaction"]["Chunked"] =
        json!({"MaxCalls":4,"MaxTotalOutputTokens":16384,"MaxSourceBytes":65536});
    Chunked["Prompts"]["CompactChunk"] = Recipe["Prompts"]["Compact"].clone();
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        1,
        Chunked,
    )
    .await
    .unwrap();
    Recipe["Revision"] = json!(3);
    Recipe["Compaction"]["MaxSummaryTokens"] = json!(4096);
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        2,
        Recipe,
    )
    .await
    .unwrap();
}
