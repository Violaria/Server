use super::*;
use ArmillaryServerPorts::Gateway::Operations::{
    RemoteCompletion, RemoteOperationResult, RemoteTermination,
};
impl ExternalModel {
    pub(super) async fn RemoteResult(
        &self,
        Context: &ArmillaryServerPorts::InferenceContext<'_>,
        Operation: &ModelOperationResult,
        Events: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        assert_eq!(
            Operation.Origin,
            ArmillaryServerPorts::Native::Origin(Context, "Fixture.Native")?
        );
        if self
            .Evidence
            .RemoteBlocked
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            let mut Operation = Operation.clone();
            Operation.State = "Running".into();
            return Ok(RemoteOperationResult::Pending {
                Operation,
                Response: "{\"State\":\"Running\"}".into(),
            });
        }
        let mut Remote = self.Evidence.Remote.lock().await;
        let (Message, Tokens, Polled) = Remote
            .get_mut(&Operation.RemoteId)
            .expect("existing remote job");
        if !*Polled {
            *Polled = true;
            let mut Operation = Operation.clone();
            Operation.State = "Running".into();
            return Ok(RemoteOperationResult::Pending {
                Operation,
                Response: "{\"State\":\"Running\"}".into(),
            });
        }
        if self
            .Evidence
            .RemoteLoseReply
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Fault::New("Model.Unavailable", "Fixture lost a GET reply"));
        }
        let Usage = serde_json::from_value(json!({"Quantities":[{"Metric":"Output","Unit":"Token","Quantity":Tokens.to_string(),"Provenance":"Reported"}]})).unwrap();
        Events.Usage(&Usage).await?;
        Ok(RemoteOperationResult::Completed(Box::new(
            RemoteCompletion {
                Output: ModelOutput {
                    Message: Message.clone(),
                    OutputTokens: *Tokens,
                },
                Receipt: RemoteTermination {
                    Origin: Operation.Origin.clone(),
                    RemoteId: Operation.RemoteId.clone(),
                    State: "Completed".into(),
                    Response: "{\"fixture\":\"complete\"}".into(),
                    Usage,
                },
            },
        )))
    }
}
#[tokio::test]
async fn BackgroundMainChildSummaryAndWorkflowUseOriginalSampling() {
    ExerciseNativeLoops(false, "Background").await;
}
#[tokio::test]
async fn BackgroundRoutedLoopsKeepTheFrozenTargetAndNativeToolContinuation() {
    ExerciseNativeLoops(true, "Background").await;
}

#[tokio::test]
async fn RestartResumesOnlyKnownRemoteIdentityOnOriginalRunAndBudget() {
    use ArmillaryServerPorts::SamplingJournal;
    use std::sync::atomic::Ordering;
    for Known in [true, false] {
        let Dir = tempfile::tempdir().unwrap();
        std::fs::write(
            Dir.path().join("evidence.txt"),
            "remote source survives Host restart",
        )
        .unwrap();
        let Config: HostConfig = serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()},"ReadDescription":"Read text."})).unwrap();
        let Evidence = Arc::new(Evidence::default());
        Evidence.RemoteBlocked.store(true, Ordering::SeqCst);
        Evidence
            .RemoteWithoutReceipt
            .store(!Known, Ordering::SeqCst);
        let Host = Host::Open(Config.clone(), Extensions(&Evidence))
            .await
            .unwrap();
        *Evidence.Responses.lock().await = Some(Arc::new(
            ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
        ));
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"main","Revision":1,"Driver":"fixtureMain","Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}})).await.unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":"main","Revision":1,"Instance":{"Id":"main"},"ProviderModel":"main","ContextTokens":32768,"MaxOutputTokens":128,"Capabilities":["Chat"],"Parameters":{"Native":{"exact":true}},"Recipe":{"Version":"1","Profile":"Background"}})).await.unwrap();
        crate::ModelRoutes::Single(&Host.Store, "main", 1).await;
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes",0,json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"main"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":512,"TimeoutSeconds":60}})).await.unwrap();
        let Session = Host
            .CreateSession(
                &ArmillaryServerCore::Caller::LocalOwner,
                serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                    .unwrap(),
            )
            .await
            .unwrap()
            .Id;
        let Run = Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "original",
                serde_json::from_value(json!({"Input":"Read source."})).unwrap(),
            )
            .await
            .unwrap();
        let Attempt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let Page = Host
                    .Store
                    .GatewayUsage(
                        &serde_json::from_value(
                            json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                if let Some(Entry) = Page
                    .Items
                    .iter()
                    .find(|Entry| Entry.Call.Purpose == GatewayPurpose::Generate)
                    && !Evidence.Remote.lock().await.is_empty()
                    && (!Known
                        || Host
                            .Store
                            .GatewayOperation(&Entry.Attempt.AttemptId)
                            .await
                            .unwrap()
                            .is_some())
                {
                    break Entry.Attempt.AttemptId.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let Before = Host
            .Store
            .Journal(&Session, &Run.Id)
            .BudgetState()
            .await
            .unwrap();
        Host.Stop().await;
        drop(Host);
        let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
        *Evidence.Responses.lock().await = Some(Arc::new(
            ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
        ));
        Evidence.RemoteBlocked.store(false, Ordering::SeqCst);
        if Known {
            tokio::time::timeout(Duration::from_secs(5), async {
                while Host
                    .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                    .await
                    .unwrap()
                    .State
                    == RunState::Interrupted
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            Wait(&Host, &Session, &Run.Id, false).await;
            let After = Host
                .Store
                .Journal(&Session, &Run.Id)
                .BudgetState()
                .await
                .unwrap();
            assert_eq!(Before.DeadlineAt, After.DeadlineAt);
            assert_eq!(After.Turns, 2);
            assert_eq!(After.OwnTokens, 8);
            assert!(
                Host.Store
                    .GatewayResponse(&Attempt)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert_eq!(
                Evidence
                    .Calls
                    .lock()
                    .await
                    .iter()
                    .filter(|Call| Call["Kind"] == "infer")
                    .count(),
                2
            );
        } else {
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(
                Host.Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                    .await
                    .unwrap()
                    .State,
                RunState::Interrupted
            );
            assert_eq!(
                Evidence
                    .Calls
                    .lock()
                    .await
                    .iter()
                    .filter(|Call| Call["Kind"] == "infer")
                    .count(),
                1
            );
            assert!(
                Host.Store
                    .GatewayOperation(&Attempt)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                Host.Store.GatewayAttempt(&Attempt).await.unwrap().State,
                GatewayAttemptState::Uncertain
            );
        }
        Host.Stop().await;
    }
}

#[tokio::test]
async fn ChildAndWorkflowRecoveryReuseOriginalRemoteSamplingUnderNewEpoch() {
    use std::sync::atomic::Ordering;
    for ChildMode in [true, false] {
        let (_Dir, Host, Evidence, Session) = Candidates::Setup(Value::Null).await;
        Evidence.RemoteBlocked.store(true, Ordering::SeqCst);
        let Child = if ChildMode {
            Some(Host.StartAgent(&ArmillaryServerCore::Caller::LocalOwner, &Session,"remote-child",&serde_json::from_value(json!({"Agent":"helper","Input":"Read evidence.","Origin":{"Kind":"Host"},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":4,"MaxOutputTokens":512,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).unwrap()).await.unwrap())
        } else {
            let Run = Host
                .StartRun(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Session,
                    "remote-flow",
                    serde_json::from_value(
                        json!({"Input":"Run review.","Workflow":{"Workflow":"flow","Input":{}}}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            Wait(&Host, &Session, &Run.Id, true).await;
            None
        };
        let Entry = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let Page = Host
                    .Store
                    .GatewayUsage(
                        &serde_json::from_value(
                            json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                if let Some(Entry) = Page
                    .Items
                    .into_iter()
                    .find(|Entry| Entry.Call.Purpose == GatewayPurpose::Generate)
                    && Host
                        .Store
                        .GatewayOperation(&Entry.Attempt.AttemptId)
                        .await
                        .unwrap()
                        .is_some()
                {
                    break Entry;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let Old = ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: Entry.Call.Owner.clone(),
            Fence: Entry.Call.ExecutionFence.clone(),
        };
        let Config = Host.Config.clone();
        Host.Stop().await;
        drop(Host);
        let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
        *Evidence.Responses.lock().await = Some(Arc::new(
            ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
        ));
        if let Some(Child) = &Child {
            Host.RecoverAgent(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Child.AgentId,
                &Child.ExecutionId,
                "resume-remote",
            )
            .await
            .unwrap();
        } else {
            let GatewayCallOwner::Workflow(Owner) = &Entry.Call.Owner else {
                panic!("workflow owner")
            };
            Host.ResumeWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Owner.JobId,
            )
            .await
            .unwrap();
        }
        assert!(
            Host.Store
                .AuthorizeGatewayOperation(&Entry.Attempt.AttemptId, &Old)
                .await
                .is_err()
        );
        Evidence.RemoteBlocked.store(false, Ordering::SeqCst);
        if let Some(Child) = &Child {
            let Completed = Host
                .WaitAgent(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Session,
                    &Child.AgentId,
                    &Child.ExecutionId,
                    5000,
                )
                .await
                .unwrap();
            assert_eq!(
                Completed.State,
                AgentExecutionState::Completed,
                "{Completed:?}"
            );
        } else {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let Jobs = Host
                        .Jobs(&ArmillaryServerCore::Caller::LocalOwner, &Session, None)
                        .await
                        .unwrap();
                    if Jobs.Items[0].State == JobState::Completed {
                        break;
                    }
                    assert!(
                        !matches!(Jobs.Items[0].State, JobState::Failed | JobState::Cancelled),
                        "{:?}",
                        Jobs.Items[0]
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(
            Evidence
                .Calls
                .lock()
                .await
                .iter()
                .filter(|Call| Call["Kind"] == "infer")
                .count(),
            2
        );
        let Saved = Host
            .Store
            .GatewayAttempt(&Entry.Attempt.AttemptId)
            .await
            .unwrap();
        assert_eq!(Saved.ExecutionBudget, Entry.Attempt.ExecutionBudget);
        assert_eq!(Saved.WorkflowBudget, Entry.Attempt.WorkflowBudget);
        assert_eq!(Saved.State, GatewayAttemptState::Settled);
        Host.Stop().await;
    }
}

#[tokio::test]
async fn CancelledRemoteJobRetriesCleanupAfterRestartWithoutPublishingTools() {
    use ArmillaryServerPorts::{SamplingJournal, TranscriptJournal};
    use std::sync::atomic::Ordering;
    let (_Dir, Host, Evidence, Session) = Candidates::Setup(Value::Null).await;
    Evidence.RemoteBlocked.store(true, Ordering::SeqCst);
    Evidence.CancelFailures.store(1, Ordering::SeqCst);
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "cancel-remote",
            serde_json::from_value(json!({"Input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    let Attempt = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Page = Host
                .Store
                .GatewayUsage(
                    &serde_json::from_value(
                        json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            if let Some(Entry) = Page
                .Items
                .into_iter()
                .find(|Entry| Entry.Call.Purpose == GatewayPurpose::Generate)
                && Host
                    .Store
                    .GatewayOperation(&Entry.Attempt.AttemptId)
                    .await
                    .unwrap()
                    .is_some()
            {
                break Entry.Attempt.AttemptId;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    Host.Cancel(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if Host
                .Store
                .GatewayAttempt(&Attempt)
                .await
                .unwrap()
                .ErrorCode
                .as_deref()
                == Some("Model.CleanupPending")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Config = Host.Config.clone();
    Host.Stop().await;
    drop(Host);
    let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if Host.Store.GatewayAttempt(&Attempt).await.unwrap().State
                == GatewayAttemptState::Settled
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let Response = Host.Store.GatewayResponse(&Attempt).await.unwrap().unwrap();
    assert_eq!(Response.Payload["RemoteTermination"]["State"], "Cancelled");
    let Journal = Host.Store.Journal(&Session, &Run.Id);
    assert!(
        Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .all(|Message| Message.Role != "Assistant" && Message.Role != "Tool")
    );
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!((Budget.OwnTokens, Budget.ReservedTokens), (4, 0));
    assert_eq!(
        Host.Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State,
        RunState::Cancelled
    );
    let Calls = Evidence.Calls.lock().await;
    assert_eq!(
        Calls.iter().filter(|Call| Call["Kind"] == "infer").count(),
        1
    );
    assert_eq!(
        Calls.iter().filter(|Call| Call["Kind"] == "Cancel").count(),
        2
    );
    drop(Calls);
    Host.Stop().await;
}

#[tokio::test]
async fn ARecoveryRefusedForADisabledInstanceProceedsOnceItIsEnabled() {
    use ArmillaryServerPorts::SamplingJournal;
    use std::sync::atomic::Ordering;
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(
        Dir.path().join("evidence.txt"),
        "remote source survives Host restart",
    )
    .unwrap();
    let Config: HostConfig = serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()},"ReadDescription":"Read text."})).unwrap();
    let Evidence = Arc::new(Evidence::default());
    Evidence.RemoteBlocked.store(true, Ordering::SeqCst);
    Evidence.RemoteWithoutReceipt.store(false, Ordering::SeqCst);
    let Host = Host::Open(Config.clone(), Extensions(&Evidence))
        .await
        .unwrap();
    *Evidence.Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
    ));
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"main","Revision":1,"Driver":"fixtureMain","Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}})).await.unwrap();
    Routes::Publish(
        &Host,
        "InstancePolicies",
        json!({"Id":"main","Revision":1,"Instance":{"Id":"main"},"Enabled":true}),
    )
    .await;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":"main","Revision":1,"Instance":{"Id":"main"},"ProviderModel":"main","ContextTokens":32768,"MaxOutputTokens":128,"Capabilities":["Chat"],"Parameters":{"Native":{"exact":true}},"Recipe":{"Version":"1","Profile":"Background"}})).await.unwrap();
    crate::ModelRoutes::Single(&Host.Store, "main", 1).await;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes",0,json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"main"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":512,"TimeoutSeconds":60}})).await.unwrap();
    let Session = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .Id;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "original",
            serde_json::from_value(json!({"Input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    let Attempt = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Page = Host
                .Store
                .GatewayUsage(
                    &serde_json::from_value(
                        json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            if let Some(Entry) = Page
                .Items
                .iter()
                .find(|Entry| Entry.Call.Purpose == GatewayPurpose::Generate)
                && !Evidence.Remote.lock().await.is_empty()
                && (false
                    || Host
                        .Store
                        .GatewayOperation(&Entry.Attempt.AttemptId)
                        .await
                        .unwrap()
                        .is_some())
            {
                break Entry.Attempt.AttemptId.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Before = Host
        .Store
        .Journal(&Session, &Run.Id)
        .BudgetState()
        .await
        .unwrap();
    Host.Stop().await;
    drop(Host);
    let _ = (Attempt, Before);
    // The instance is disabled while no Host runs, so the first recovery scan
    // after the restart already finds it disabled.
    let Store = ArmillaryStore::Store::Open(&Config.DataDir).await.unwrap();
    {
        use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;
        Store.PublishGatewayConfiguration(&serde_json::from_value(json!({"OperationId":Id(),"ExpectedRevision":1,"Configuration":{"Kind":"InstancePolicies","Value":{"Id":"main","Revision":2,"Instance":{"Id":"main","Revision":1},"Enabled":false}}})).unwrap()).await.unwrap();
    }
    Store.Close().await;
    let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    *Evidence.Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
    ));
    Evidence.RemoteBlocked.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        Host.Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State,
        RunState::Interrupted
    );
    // Enabling the instance is the only change: no Run or remote operation moves.
    Routes::Publish(
        &Host,
        "InstancePolicies",
        json!({"Id":"main","Revision":3,"Instance":{"Id":"main"},"Enabled":true}),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while Host
            .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State
            == RunState::Interrupted
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the enabled instance must let the refused recovery proceed");
    Wait(&Host, &Session, &Run.Id, false).await;
    Host.Stop().await;
}
