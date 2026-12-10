use super::*;
use ArmillaryCore::MemoryArchiveAccess::MemoryArchive;

impl Fixture {
    async fn role(&self) -> VersionRef {
        let archive = VersionRef {
            id: "role-archive".into(),
            revision: 1,
        };
        self.host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "memoryArchives",0,json!({"id":archive.id,"revision":1,"identity":{"authority":self.host.hostId,"spaceId":"astronomer"},"scope":{"kind":"agentRole","key":"astronomer"},"workspaceIds":["w"],"maxSourceBytes":8192,"maxTotalBytes":1048576,"maxVersions":100})).await.unwrap();
        self.host.importMemorySource(&archive,"w",serde_json::from_value(json!({"operationId":"seed-role","sourceId":"seed","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"observatory"},"mediaType":"text/plain","content":"Observatory original coordinates are available."})).unwrap()).await.unwrap();
        let mut recipe = self.host.config("recipes", "agent", 1).await.unwrap();
        let mut policy = recipe["sourceMemory"].clone();
        policy["bindings"]["project"]["archive"] = json!(archive);
        policy["bindings"]["project"]["policy"]["visibleMessages"] = json!(true);
        policy["bindings"]["project"]["policy"]["toolResults"] = json!(true);
        // Assistant prose is deliberately excluded from this test corpus.
        self.host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "agents",0,json!({"id":"astronomer","revision":1,"modelRoute":{"id":"brain","revision":1},"prompt":{"mode":"none"},"tools":["Read"],"delegates":[],"budget":{"maxTurns":4,"maxOutputTokens":1024,"maxTokensPerTurn":128,"timeoutSeconds":30},"sourceMemory":policy,"sourceMemoryPrompt":{"mode":"none"}})).await.unwrap();
        recipe["revision"] = json!(2);
        recipe["agents"] = json!({"bindings":{"observer":{"id":"astronomer","revision":1}},"maxAgents":4,"maxActiveExecutions":2,"maxDepth":2,"maxExecutions":8,"maxInboxMessages":4,"maxInboxBytes":4096,"maxTranscriptBytes":131072});
        self.host
            .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
            .await
            .unwrap();
        self.roleIndex(&archive, "role-initial").await;
        archive
    }
    async fn roleIndex(&self, archive: &VersionRef, operation: &str) {
        let build = self
            .host
            .rebuildMemoryIndex(archive, "w", operation, Some(Chunking::default()), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let builds = self.host.memoryIndexBuilds(archive, "w").await.unwrap();
                let current = builds
                    .iter()
                    .find(|candidate| candidate.target.generation == build.target.generation)
                    .unwrap();
                assert_ne!(current.state, "failed", "{current:?}");
                if current.state == "ready" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn roleSession(&self, revision: u64) -> String {
        self.host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    anonymous: None,
                    approvalMode: None,
                    worktree: None,
                    model: None,
                    controls: None,
                    recipe: VersionRef {
                        id: "agent".into(),
                        revision,
                    }
                    .into(),
                    workspaceId: "w".into(),
                },
            )
            .await
            .unwrap()
            .id
    }
    async fn roleRun(&self, session: &str, input: &str) -> AgentAcceptance {
        let request=serde_json::from_value(json!({"agent":"observer","input":input,"origin":{"kind":"host"},"contextMode":"empty","mode":"background","budget":{"maxTurns":4,"maxOutputTokens":512,"maxTokensPerTurn":128,"timeoutSeconds":30}})).unwrap();
        let accepted = self
            .host
            .startAgent(
                &ArmillaryHost::Caller::LocalOwner,
                session,
                &ArmillaryCore::id(),
                &request,
            )
            .await
            .unwrap();
        let result = self
            .host
            .waitAgent(
                &ArmillaryHost::Caller::LocalOwner,
                session,
                &accepted.agentId,
                &accepted.executionId,
                15000,
            )
            .await
            .unwrap();
        assert_eq!(result.state, AgentExecutionState::Completed, "{result:?}");
        accepted
    }
    async fn collected(&self, archive: &VersionRef, atLeast: usize) -> MemoryCaptureList {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let jobs = self.host.memoryCaptures(archive, "w").await.unwrap();
                assert!(
                    jobs.items
                        .iter()
                        .all(|job| job.state != MemoryCaptureState::Failed),
                    "{jobs:?}"
                );
                if jobs.items.len() >= atLeast
                    && jobs
                        .items
                        .iter()
                        .all(|job| job.state == MemoryCaptureState::Captured)
                {
                    break jobs;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn stableRoleCollectsPrivateOriginalsAndRecallsAcrossSessionsWithoutParentMemory() {
    let fixture = Fixture::new(false).await;
    let archive = fixture.role().await;
    let first = fixture.roleSession(2).await;
    let acceptance = fixture
        .roleRun(&first, "Saturn calibration ratio 91273 two-turn")
        .await;
    let jobs = fixture.collected(&archive, 2).await;
    assert_eq!(jobs.items.len(), 2); // delegated input and committed Read result, no assistant assertions
    let definition: MemoryArchiveDefinition = serde_json::from_value(
        fixture
            .host
            .config("memoryArchives", &archive.id, 1)
            .await
            .unwrap(),
    )
    .unwrap();
    for job in &jobs.items {
        let original = fixture
            .host
            .store
            .readSource(&definition, "w", job.source.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            original.version.provenance.execution,
            Some(MemoryExecutionScope::Agent(AgentMemoryExecution {
                kind: "agent".into(),
                agentId: acceptance.agentId.clone(),
                executionId: acceptance.executionId.clone()
            }))
        );
        if original.version.provenance.kind == MemorySourceKind::Message {
            assert_eq!(original.version.actor, MemorySourceActor::Derived);
            assert_eq!(original.content, "Saturn calibration ratio 91273 two-turn");
        } else {
            assert!(original.content.contains("file observation"));
        }
    }
    assert!(
        fixture
            .host
            .memoryCaptures(&fixture.archive, "w")
            .await
            .unwrap()
            .items
            .is_empty()
    );
    fixture.roleIndex(&archive, "after-private-capture").await;
    let second = fixture.roleSession(2).await;
    let acceptance = fixture
        .roleRun(&second, "What is the Saturn calibration ratio?")
        .await;
    let requests = fixture.backend.requests.lock().await;
    let frame = evidence(requests.last().unwrap());
    assert!(frame["items"].as_array().unwrap().iter().any(|item| {
        item["evidence"]["content"]
            .as_str()
            .unwrap()
            .contains("91273")
    }));
    // Inspect recalled text, not opaque query IDs/digests that can randomly contain these digits.
    assert!(frame["items"].as_array().unwrap().iter().all(|item| {
        !item["evidence"]["content"]
            .as_str()
            .unwrap()
            .contains("7315")
    }));
    assert_eq!(
        frame["context"]["execution"]["executionId"],
        acceptance.executionId
    );
    let firstQuery = evidence(&requests[0])["context"]["recalls"][0]["queryId"].clone();
    assert_ne!(firstQuery, frame["context"]["recalls"][0]["queryId"]);
    drop(requests);
    let snapshot = fixture
        .host
        .store
        .agentExecutionSnapshot(&second, &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    assert!(snapshot.recipe.compaction.is_none() && snapshot.recipe.memory.is_none());
    assert_eq!(
        snapshot.memoryArchives.unwrap()["project"].identity.spaceId,
        "astronomer"
    );
    use ArmillaryCore::Journal;
    let journal = fixture
        .host
        .store
        .agentJournal(
            &second,
            &acceptance.agentId,
            &acceptance.executionId,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    let saved = journal.sourceMemoryContext().await.unwrap().unwrap();
    assert_eq!(json!(saved), frame["context"]);
    let backup = fixture._dir.path().join("role-backup");
    fixture.host.store.backup(&backup).await.unwrap();
    let restored = fixture._dir.path().join("role-restored");
    ArmillaryStore::Store::restore(&backup, &restored)
        .await
        .unwrap();
    let restored = ArmillaryStore::Store::open(&restored).await.unwrap();
    let journal = restored
        .agentJournal(
            &second,
            &acceptance.agentId,
            &acceptance.executionId,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(journal.sourceMemoryContext().await.unwrap(), Some(saved));

    fixture.host.stop().await;
}

#[tokio::test]
async fn workflowRolesHaveIndependentFrozenQueriesAndOriginalNodesKeepNoRecall() {
    let fixture = Fixture::new(false).await;
    let archive = fixture.role().await;
    let node = |id: &str, memory: bool| {
        let mut config =
            json!({"maxTurns":2,"maxOutputTokens":256,"maxTokensPerTurn":128,"tools":[]});
        if memory {
            config["sourceMemoryRole"] = json!("observer");
            if id == "a" {
                config["tools"] = json!(["Read"]);
            }
        }
        json!({"id":id,"kind":if memory{"agentMemory"}else{"agent"},"config":config,"input":if id=="a"{"Observatory original coordinates two-turn"}else{"Observatory original coordinates"},"dependsOn":[],"timeoutSeconds":30,"maxAttempts":2})
    };
    fixture.host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "workflows",0,json!({"id":"observe","revision":1,"inputSchema":{"type":"object"},"outputSchema":{},"nodes":[node("a",true),node("b",true),node("old",false)],"output":{"$step":"a","pointer":""},"maxConcurrent":2,"timeoutSeconds":60})).await.unwrap();
    let mut recipe = fixture.host.config("recipes", "agent", 2).await.unwrap();
    recipe["revision"] = json!(3);
    recipe["workflowBindings"] = json!({"observe":{"id":"observe","revision":1}});
    recipe["permissions"]["allowedTools"]
        .as_array_mut()
        .unwrap()
        .push(json!("StartJob"));
    recipe["permissions"]["requireApproval"] = json!(["StartJob"]);
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 2, recipe)
        .await
        .unwrap();
    let session = fixture.roleSession(3).await;
    let run: RunRequest = serde_json::from_value(
        json!({"input":"Run observation","workflow":{"workflow":"observe","input":{}}}),
    )
    .unwrap();
    fixture
        .host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "workflow",
            run,
        )
        .await
        .unwrap();
    let job = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let snapshot = fixture
                .host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
                .await
                .unwrap();
            for approval in snapshot["approvals"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|approval| approval["status"] == "pending")
            {
                let deps = &approval["preview"]["job"]["prepared"]["nodeDependencies"];
                assert!(deps.to_string().contains("role-archive"));
                fixture
                    .host
                    .decidePreparedApproval(
                        &ArmillaryHost::Caller::LocalOwner,
                        approval["id"].as_str().unwrap(),
                        "approve",
                        approval["preview"]["digest"].as_str(),
                    )
                    .await
                    .unwrap();
            }
            let jobs = fixture
                .host
                .jobs(&ArmillaryHost::Caller::LocalOwner, &session, None)
                .await
                .unwrap();
            if let Some(job) = jobs.items.first() {
                assert_ne!(
                    job.state,
                    JobState::Failed,
                    "{:?}",
                    fixture
                        .host
                        .job(&ArmillaryHost::Caller::LocalOwner, &session, &job.id)
                        .await
                        .unwrap()
                        .error
                );
                if job.state == JobState::Completed {
                    break job.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let captures = fixture.collected(&archive, 3).await;
    assert_eq!(captures.items.len(), 3);
    assert_eq!(
        captures
            .items
            .iter()
            .filter(|capture| capture.provenance.kind == MemorySourceKind::ToolResult)
            .count(),
        1
    );
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 4);
    let frames: Vec<Value> = requests
        .iter()
        .filter(|request| request.to_string().contains("sourceMemory"))
        .map(evidence)
        .collect();
    assert_eq!(frames.len(), 3);
    let queries: std::collections::BTreeSet<_> = frames
        .iter()
        .map(|frame| frame["context"]["recalls"][0]["queryId"].as_str().unwrap())
        .collect();
    assert_eq!(queries.len(), 2);
    let matching: Vec<_> = frames
        .iter()
        .filter(|frame| frame["context"]["execution"]["stepPath"] == "a")
        .collect();
    assert_eq!(matching.len(), 2);
    assert_eq!(matching[0]["context"], matching[1]["context"]);
    for frame in &frames {
        assert_eq!(frame["context"]["execution"]["jobId"], job.id);
        assert!(matches!(
            frame["context"]["execution"]["stepPath"].as_str(),
            Some("a" | "b")
        ));
        assert!(
            frame["items"][0]["evidence"]["content"]
                .as_str()
                .unwrap()
                .contains("coordinates")
        );
    }
    drop(requests);
    fixture.host.stop().await;
}
