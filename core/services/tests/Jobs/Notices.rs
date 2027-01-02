use super::*;
use ArmillaryServerPorts::{RunJournal, ToolJournal, TranscriptJournal};
use tokio_util::sync::CancellationToken;

fn Notices(Messages: &[Message], Job: &str) -> Vec<Value> {
    Messages
        .iter()
        .filter(|Message| Message.Id.starts_with(&format!("jobResult:{Job}")))
        .map(|Message| {
            assert_eq!(Message.Role, "User");
            let Source = Message.Source.as_ref().unwrap();
            assert_eq!(
                (Source.Kind.as_str(), Source.TaskId.as_str()),
                ("JobNotice", Job)
            );
            assert!(Source.NominalUnixMs > 0);
            serde_json::from_str(Message.Blocks[0].Text.as_deref().unwrap()).unwrap()
        })
        .collect()
}
fn Request(Input: &str) -> RunRequest {
    RunRequest {
        TimeZone: None,
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Skill: None,
        Workflow: None,
        Input: Input.into(),
        AttemptOf: None,
        Driven: None,
        Attachments: None,
    }
}

#[tokio::test]
async fn ANoticeReachesItsRunAtTheNextToolRoundOnce() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Executor = Arc::new(Fixture {
        Release: Semaphore::new(0),
        Started: Semaphore::new(0),
    });
    let Manager = JobManager::New(Store.clone(), Config(), vec![Executor.clone()]).unwrap();
    let Result = Submit(&Manager, &Store, &Context, "First", "Fixture", json!({})).await;
    let Id = Result.Content["JobId"].as_str().unwrap().to_owned();
    Executor.Started.acquire().await.unwrap().forget();
    let Journal = Store.Journal("Session", &Context.RunId);
    Journal.FinishCall(&Result).await.unwrap();
    assert!(
        Store
            .PendingJobNotices("Session", &Context.RunId)
            .await
            .unwrap()
            .is_empty()
    );
    Executor.Release.add_permits(1);
    WaitJob(&Store, &Id, JobState::Completed).await;
    assert_eq!(
        Store
            .PendingJobNotices("Session", &Context.RunId)
            .await
            .unwrap(),
        vec![Id.clone()]
    );
    Journal.ConsumeInputs(false).await.unwrap();
    Journal.ConsumeInputs(false).await.unwrap();
    let Delivered = Notices(&Journal.Messages().await.unwrap(), &Id);
    assert_eq!(Delivered.len(), 1);
    assert_eq!(Delivered[0]["JobId"], Id);
    assert_eq!(Delivered[0]["Kind"], "Fixture");
    assert_eq!(Delivered[0]["State"], "Completed");
    assert!(
        Delivered[0]["Summary"]
            .as_str()
            .unwrap()
            .contains("Finished")
    );
    assert!(
        Store
            .PendingJobNotices("Session", &Context.RunId)
            .await
            .unwrap()
            .is_empty()
    );
    Manager.Stop().await;
}

#[tokio::test]
async fn ANoticeOfAnEndedRunOpensTheNextRunAfterARestart() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Executor = Arc::new(Fixture {
        Release: Semaphore::new(0),
        Started: Semaphore::new(0),
    });
    let Manager = JobManager::New(Store.clone(), Config(), vec![Executor.clone()]).unwrap();
    let Result = Submit(&Manager, &Store, &Context, "First", "Fixture", json!({})).await;
    let Id = Result.Content["JobId"].as_str().unwrap().to_owned();
    Executor.Started.acquire().await.unwrap().forget();
    let Journal = Store.Journal("Session", &Context.RunId);
    Journal.FinishCall(&Result).await.unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    Executor.Release.add_permits(1);
    WaitJob(&Store, &Id, JobState::Completed).await;
    Manager.Stop().await;
    Store.Close().await;
    // The notice is durable: a restarted Host delivers it to the next Run.
    let Store = Store::Open(Dir.path()).await.unwrap();
    let (Second, Accepted) = Store
        .AcceptRun("Session", "Second", &Request("next question"))
        .await
        .unwrap();
    assert!(Accepted);
    let Journal = Store.Journal("Session", &Second.Id);
    let Messages = Journal.Messages().await.unwrap();
    assert_eq!(Notices(&Messages, &Id).len(), 1);
    // The notice comes before the new input, which stays the latest user text.
    let Count = Messages.len();
    assert!(Messages[Count - 2].Id.starts_with("jobResult:"));
    assert_eq!(
        Messages[Count - 1].Blocks[0].Text.as_deref(),
        Some("next question")
    );
    Journal.Transition(RunState::Running, None).await.unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    let (Third, _) = Store
        .AcceptRun("Session", "third", &Request("another"))
        .await
        .unwrap();
    let Messages = Store
        .Journal("Session", &Third.Id)
        .Messages()
        .await
        .unwrap();
    assert_eq!(Notices(&Messages, &Id).len(), 1);
}

#[tokio::test]
async fn WaitingForAJobReturnsWhenItFinishesOrTheWaitEnds() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Executor = Arc::new(Fixture {
        Release: Semaphore::new(0),
        Started: Semaphore::new(0),
    });
    let Manager = JobManager::New(Store.clone(), Config(), vec![Executor.clone()]).unwrap();
    let Result = Submit(&Manager, &Store, &Context, "First", "Fixture", json!({})).await;
    let Id = Result.Content["JobId"].as_str().unwrap().to_owned();
    Executor.Started.acquire().await.unwrap().forget();
    let Caller = CancellationToken::new();
    let Begun = tokio::time::Instant::now();
    let View = Manager.WaitJob("Session", &Id, 200, &Caller).await.unwrap();
    assert_eq!(View.Summary.State, JobState::Running);
    assert!(Begun.elapsed() >= Duration::from_millis(200));
    let Waiting = {
        let Manager = Manager.clone();
        let Id = Id.clone();
        tokio::spawn(async move {
            Manager
                .WaitJob("Session", &Id, 30_000, &CancellationToken::new())
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let Begun = tokio::time::Instant::now();
    Executor.Release.add_permits(1);
    let View = tokio::time::timeout(Duration::from_secs(10), Waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(View.Summary.State, JobState::Completed);
    assert!(Begun.elapsed() < Duration::from_secs(10));
    // A settled Job returns at once.
    let Begun = tokio::time::Instant::now();
    Manager
        .WaitJob("Session", &Id, 30_000, &Caller)
        .await
        .unwrap();
    assert!(Begun.elapsed() < Duration::from_secs(1));
    Manager.Stop().await;
}
