use crate::*;
/// Idle time after which a prompt cache has expired, for drivers that declare none.
const PromptCacheSeconds: u64 = 300;
impl ServerCore {
    /// After `run` ends, waits out the prompt cache lifetime and compacts the Session if it is
    /// still idle and its context is past half of its compaction window.
    pub(crate) fn ScheduleIdleCompaction(self: &Arc<Self>, Session: String, Run: String) {
        if self.Shutdown.is_cancelled() {
            return;
        }
        let Host = self.clone();
        tokio::spawn(async move {
            let Idle = Host.PromptCacheLifetime(&Run).await;
            tokio::select! {
                _ = Host.Shutdown.cancelled() => return,
                _ = tokio::time::sleep(Idle) => {}
            }
            if let Err(Error) = Host.IdleCompaction(&Session, &Run).await
                && Error.Code != "Run.Active"
            {
                eprintln!(
                    "Idle compaction of Session {Session} failed: {}",
                    Error.Code
                );
            }
        });
    }
    /// How long the provider of `run`'s instance keeps an unused prompt cache: the next
    /// request after it pays for the whole context again.
    async fn PromptCacheLifetime(&self, Run: &str) -> std::time::Duration {
        let Instance = self
            .Store
            .RunSnapshot(Run)
            .await
            .ok()
            .map(|Snapshot| Snapshot.Instance);
        let Seconds = Instance
            .and_then(|Instance| {
                let Declared = self
                    .Gateway
                    .ModelsDriver()
                    .Manifests()
                    .into_iter()
                    .find(|Manifest| Manifest.Id.as_str() == Instance.Driver.as_str())
                    .and_then(|Manifest| Manifest.PromptCacheSeconds);
                ArmillaryDrivers::Native::PromptCacheSeconds(&Instance, Declared)
            })
            .unwrap_or(PromptCacheSeconds);
        std::time::Duration::from_secs(Seconds)
    }
    async fn IdleCompaction(self: &Arc<Self>, Session: &str, Run: &str) -> Result<()> {
        if self.Store.Session(Session).await?.State != ArmillaryProtocol::SessionState::Active {
            return Ok(());
        }
        let Finished = self.Store.Run(Run).await?;
        if Finished.State != RunState::Completed
            || Finished
                .Compaction
                .as_ref()
                .is_some_and(|Request| Request.Origin.is_some())
        {
            return Ok(());
        }
        let Snapshot = self.Store.RunSnapshot(Run).await?;
        // The Session's own setting decides before its owner's.
        let Enabled = match self.Store.SessionSettings(Session).await?.IdleCompaction {
            Some(Enabled) => Enabled,
            None => Snapshot
                .CompactionWindow
                .as_ref()
                .is_none_or(|Layers| Layers.IdleCompaction),
        };
        let Automatic = Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .is_some_and(|Policy| Policy.Automatic.is_some());
        if !Enabled || !Automatic {
            return Ok(());
        }
        let Some(Reading) = self.Store.IdleCompactionReading(Session, Run).await? else {
            return Ok(());
        };
        let Window = Reading.Compaction.as_ref().map_or_else(
            || {
                ArmillaryServerPorts::AutomaticCompaction::Window(
                    &Snapshot,
                    Reading.EffectiveContextTokens,
                )
                .0
            },
            |Compaction| Compaction.WindowTokens,
        );
        if !ArmillaryServerPorts::AutomaticCompaction::IdleDue(&Reading, Window) {
            return Ok(());
        }
        let Request = RunRequest {
            TimeZone: None,
            Input: "/compact".into(),
            Compaction: Some(ArmillaryProtocol::CompactionRequest {
                Instructions: None,
                Reuse: None,
                Origin: Some("Idle".into()),
            }),
            CompactionWindow: None,
            Controls: None,
            Skill: None,
            AttemptOf: None,
            Driven: None,
            Workflow: None,
            Attachments: None,
        };
        let Caller = self.Store.RunDispatchCaller(Run).await?;
        self.StartSelected(
            &Caller,
            ExecutionActor::Host(HostActor {
                Kind: "Host".into(),
                Task: "idleCompaction".into(),
            }),
            Session,
            &format!("idle:{Run}"),
            Request,
            None,
        )
        .await
        .map(|_| ())
    }
}
