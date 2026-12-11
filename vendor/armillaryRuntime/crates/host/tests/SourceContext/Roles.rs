use super::*;
use ArmillaryCore::MemoryArchiveAccess::MemoryArchive;

impl Fixture {
    async fn Role(&self) -> VersionRef {
        let Archive = VersionRef {
            Id: "role-archive".into(),
            Revision: 1,
        };
        self.Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "MemoryArchives",0,json!({"Id":Archive.Id,"Revision":1,"Identity":{"Authority":self.Host.HostId,"SpaceId":"astronomer"},"Scope":{"Kind":"AgentRole","Key":"astronomer"},"WorkspaceIds":["w"],"MaxSourceBytes":8192,"MaxTotalBytes":1048576,"MaxVersions":100})).await.unwrap();
        self.Host.ImportMemorySource(&Archive,"w",serde_json::from_value(json!({"OperationId":"seed-role","SourceId":"seed","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"observatory"},"MediaType":"text/plain","Content":"Observatory original coordinates are available."})).unwrap()).await.unwrap();
        let mut Recipe = self.Host.Config("Recipes", "Agent", 1).await.unwrap();
        let mut Policy = Recipe["SourceMemory"].clone();
        Policy["Bindings"]["Project"]["Archive"] = json!(Archive);
        Policy["Bindings"]["Project"]["Policy"]["VisibleMessages"] = json!(true);
        Policy["Bindings"]["Project"]["Policy"]["ToolResults"] = json!(true);
        // Assistant prose is deliberately excluded from this test corpus.
        self.Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Agents",0,json!({"Id":"astronomer","Revision":1,"ModelRoute":{"Id":"brain","Revision":1},"Prompt":{"Mode":"None"},"Tools":["Read"],"Delegates":[],"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"MaxTokensPerTurn":128,"TimeoutSeconds":30},"SourceMemory":Policy,"SourceMemoryPrompt":{"Mode":"None"}})).await.unwrap();
        Recipe["Revision"] = json!(2);
        Recipe["Agents"] = json!({"Bindings":{"observer":{"Id":"astronomer","Revision":1}},"MaxAgents":4,"MaxActiveExecutions":2,"MaxDepth":2,"MaxExecutions":8,"MaxInboxMessages":4,"MaxInboxBytes":4096,"MaxTranscriptBytes":131072});
        self.Host
            .PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Recipes", 1, Recipe)
            .await
            .unwrap();
        self.RoleIndex(&Archive, "role-initial").await;
        Archive
    }
    async fn RoleIndex(&self, Archive: &VersionRef, Operation: &str) {
        let Build = self
            .Host
            .RebuildMemoryIndex(Archive, "w", Operation, Some(Chunking::default()), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let Builds = self.Host.MemoryIndexBuilds(Archive, "w").await.unwrap();
                let Current = Builds
                    .iter()
                    .find(|Candidate| Candidate.Target.Generation == Build.Target.Generation)
                    .unwrap();
                assert_ne!(Current.State, "Failed", "{Current:?}");
                if Current.State == "Ready" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn RoleSession(&self, Revision: u64) -> String {
        self.Host
            .CreateSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    Anonymous: None,
                    ApprovalMode: None,
                    Worktree: None,
                    Model: None,
                    Controls: None,
                    Recipe: VersionRef {
                        Id: "Agent".into(),
                        Revision,
                    }
                    .into(),
                    WorkspaceId: "w".into(),
                },
            )
            .await
            .unwrap()
            .Id
    }
    async fn RoleRun(&self, Session: &str, Input: &str) -> AgentAcceptance {
        let Request=serde_json::from_value(json!({"Agent":"observer","Input":Input,"Origin":{"Kind":"Host"},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":4,"MaxOutputTokens":512,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).unwrap();
        let Accepted = self
            .Host
            .StartAgent(
                &ArmillaryHost::Caller::LocalOwner,
                Session,
                &ArmillaryCore::Id(),
                &Request,
            )
            .await
            .unwrap();
        let Result = self
            .Host
            .WaitAgent(
                &ArmillaryHost::Caller::LocalOwner,
                Session,
                &Accepted.AgentId,
                &Accepted.ExecutionId,
                15000,
            )
            .await
            .unwrap();
        assert_eq!(Result.State, AgentExecutionState::Completed, "{Result:?}");
        Accepted
    }
    async fn Collected(&self, Archive: &VersionRef, AtLeast: usize) -> MemoryCaptureList {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let Jobs = self.Host.MemoryCaptures(Archive, "w").await.unwrap();
                assert!(
                    Jobs.Items
                        .iter()
                        .all(|Job| Job.State != MemoryCaptureState::Failed),
                    "{Jobs:?}"
                );
                if Jobs.Items.len() >= AtLeast
                    && Jobs
                        .Items
                        .iter()
                        .all(|Job| Job.State == MemoryCaptureState::Captured)
                {
                    break Jobs;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn StableRoleCollectsPrivateOriginalsAndRecallsAcrossSessionsWithoutParentMemory() {
    let Fixture = Fixture::New(false).await;
    let Archive = Fixture.Role().await;
    let First = Fixture.RoleSession(2).await;
    let Acceptance = Fixture
        .RoleRun(&First, "Saturn calibration ratio 91273 two-turn")
        .await;
    let Jobs = Fixture.Collected(&Archive, 2).await;
    assert_eq!(Jobs.Items.len(), 2); // delegated input and committed Read result, no assistant assertions
    let Definition: MemoryArchiveDefinition = serde_json::from_value(
        Fixture
            .Host
            .Config("MemoryArchives", &Archive.Id, 1)
            .await
            .unwrap(),
    )
    .unwrap();
    for Job in &Jobs.Items {
        let Original = Fixture
            .Host
            .Store
            .ReadSource(&Definition, "w", Job.Source.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            Original.Version.Provenance.Execution,
            Some(MemoryExecutionScope::Agent(AgentMemoryExecution {
                Kind: "Agent".into(),
                AgentId: Acceptance.AgentId.clone(),
                ExecutionId: Acceptance.ExecutionId.clone()
            }))
        );
        if Original.Version.Provenance.Kind == MemorySourceKind::Message {
            assert_eq!(Original.Version.Actor, MemorySourceActor::Derived);
            assert_eq!(Original.Content, "Saturn calibration ratio 91273 two-turn");
        } else {
            assert!(Original.Content.contains("file observation"));
        }
    }
    assert!(
        Fixture
            .Host
            .MemoryCaptures(&Fixture.Archive, "w")
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    Fixture.RoleIndex(&Archive, "after-private-capture").await;
    let Second = Fixture.RoleSession(2).await;
    let Acceptance = Fixture
        .RoleRun(&Second, "What is the Saturn calibration ratio?")
        .await;
    let Requests = Fixture.Backend.Requests.lock().await;
    let Frame = Evidence(Requests.last().unwrap());
    assert!(Frame["Items"].as_array().unwrap().iter().any(|Item| {
        Item["Evidence"]["Content"]
            .as_str()
            .unwrap()
            .contains("91273")
    }));
    // Inspect recalled text, not opaque query IDs/digests that can randomly contain these digits.
    assert!(Frame["Items"].as_array().unwrap().iter().all(|Item| {
        !Item["Evidence"]["Content"]
            .as_str()
            .unwrap()
            .contains("7315")
    }));
    assert_eq!(
        Frame["Context"]["Execution"]["ExecutionId"],
        Acceptance.ExecutionId
    );
    let FirstQuery = Evidence(&Requests[0])["Context"]["Recalls"][0]["QueryId"].clone();
    assert_ne!(FirstQuery, Frame["Context"]["Recalls"][0]["QueryId"]);
    drop(Requests);
    let Snapshot = Fixture
        .Host
        .Store
        .AgentExecutionSnapshot(&Second, &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    assert!(Snapshot.Recipe.Compaction.is_none() && Snapshot.Recipe.Memory.is_none());
    assert_eq!(
        Snapshot.MemoryArchives.unwrap()["Project"].Identity.SpaceId,
        "astronomer"
    );
    use ArmillaryCore::Journal;
    let Journal = Fixture
        .Host
        .Store
        .AgentJournal(
            &Second,
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    let Saved = Journal.SourceMemoryContext().await.unwrap().unwrap();
    // The frame shows the saved selection without the Run and query identity.
    let mut Shown = json!(Saved);
    for Key in ["runId", "queryMessageId", "queryDigest"] {
        Shown.as_object_mut().unwrap().remove(Key);
    }
    assert_eq!(Shown, Frame["Context"]);
    let Backup = Fixture._Dir.path().join("role-backup");
    Fixture.Host.Store.Backup(&Backup).await.unwrap();
    let Restored = Fixture._Dir.path().join("role-restored");
    ArmillaryStore::Store::Restore(&Backup, &Restored)
        .await
        .unwrap();
    let Restored = ArmillaryStore::Store::Open(&Restored).await.unwrap();
    let Journal = Restored
        .AgentJournal(
            &Second,
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(Journal.SourceMemoryContext().await.unwrap(), Some(Saved));

    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn WorkflowRolesHaveIndependentFrozenQueriesAndOriginalNodesKeepNoRecall() {
    let Fixture = Fixture::New(false).await;
    let Archive = Fixture.Role().await;
    let Node = |Id: &str, Memory: bool| {
        let mut Config =
            json!({"MaxTurns":2,"MaxOutputTokens":256,"MaxTokensPerTurn":128,"Tools":[]});
        if Memory {
            Config["SourceMemoryRole"] = json!("observer");
            if Id == "a" {
                Config["Tools"] = json!(["Read"]);
            }
        }
        json!({"Id":Id,"Kind":if Memory{"AgentMemory"}else{"Agent"},"Config":Config,"Input":if Id=="a"{"Observatory original coordinates two-turn"}else{"Observatory original coordinates"},"DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":2})
    };
    Fixture.Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Workflows",0,json!({"Id":"observe","Revision":1,"InputSchema":{"type":"object"},"OutputSchema":{},"Nodes":[Node("a",true),Node("b",true),Node("old",false)],"Output":{"$Step":"a","Pointer":""},"MaxConcurrent":2,"TimeoutSeconds":60})).await.unwrap();
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 2).await.unwrap();
    Recipe["Revision"] = json!(3);
    Recipe["WorkflowBindings"] = json!({"observe":{"Id":"observe","Revision":1}});
    Recipe["Permissions"]["AllowedTools"]
        .as_array_mut()
        .unwrap()
        .push(json!("StartJob"));
    Recipe["Permissions"]["RequireApproval"] = json!(["StartJob"]);
    Fixture
        .Host
        .PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Recipes", 2, Recipe)
        .await
        .unwrap();
    let Session = Fixture.RoleSession(3).await;
    let Run: RunRequest = serde_json::from_value(
        json!({"Input":"Run observation","Workflow":{"Workflow":"observe","Input":{}}}),
    )
    .unwrap();
    Fixture
        .Host
        .StartRun(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            "Workflow",
            Run,
        )
        .await
        .unwrap();
    let Job = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let Snapshot = Fixture
                .Host
                .Snapshot(&ArmillaryHost::Caller::LocalOwner, &Session)
                .await
                .unwrap();
            for Approval in Snapshot["Approvals"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|Approval| Approval["Status"] == "Pending")
            {
                let Deps = &Approval["Preview"]["Job"]["Prepared"]["NodeDependencies"];
                assert!(Deps.to_string().contains("role-archive"));
                Fixture
                    .Host
                    .DecidePreparedApproval(
                        &ArmillaryHost::Caller::LocalOwner,
                        Approval["Id"].as_str().unwrap(),
                        "Approve",
                        Approval["Preview"]["Digest"].as_str(),
                    )
                    .await
                    .unwrap();
            }
            let Jobs = Fixture
                .Host
                .Jobs(&ArmillaryHost::Caller::LocalOwner, &Session, None)
                .await
                .unwrap();
            if let Some(Job) = Jobs.Items.first() {
                assert_ne!(
                    Job.State,
                    JobState::Failed,
                    "{:?}",
                    Fixture
                        .Host
                        .Job(&ArmillaryHost::Caller::LocalOwner, &Session, &Job.Id)
                        .await
                        .unwrap()
                        .Error
                );
                if Job.State == JobState::Completed {
                    break Job.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let Captures = Fixture.Collected(&Archive, 3).await;
    assert_eq!(Captures.Items.len(), 3);
    assert_eq!(
        Captures
            .Items
            .iter()
            .filter(|Capture| Capture.Provenance.Kind == MemorySourceKind::ToolResult)
            .count(),
        1
    );
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 4);
    let Frames: Vec<Value> = Requests
        .iter()
        .filter(|Request| Request.to_string().contains("SourceMemory"))
        .map(Evidence)
        .collect();
    assert_eq!(Frames.len(), 3);
    let Queries: std::collections::BTreeSet<_> = Frames
        .iter()
        .map(|Frame| Frame["Context"]["Recalls"][0]["QueryId"].as_str().unwrap())
        .collect();
    assert_eq!(Queries.len(), 2);
    let Matching: Vec<_> = Frames
        .iter()
        .filter(|Frame| Frame["Context"]["Execution"]["StepPath"] == "a")
        .collect();
    assert_eq!(Matching.len(), 2);
    assert_eq!(Matching[0]["Context"], Matching[1]["Context"]);
    for Frame in &Frames {
        assert_eq!(Frame["Context"]["Execution"]["JobId"], Job.Id);
        assert!(matches!(
            Frame["Context"]["Execution"]["StepPath"].as_str(),
            Some("a" | "b")
        ));
        assert!(
            Frame["Items"][0]["Evidence"]["Content"]
                .as_str()
                .unwrap()
                .contains("coordinates")
        );
    }
    drop(Requests);
    Fixture.Host.Stop().await;
}
