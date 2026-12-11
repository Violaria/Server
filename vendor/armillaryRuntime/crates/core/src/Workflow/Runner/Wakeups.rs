use super::*;

impl Runner {
    /// Read after a notification, node completion or the saved earliest wake time.
    /// This coordinator owns one timer; waiting leaves own no task or permit.
    pub(super) async fn WakeParked(
        &self,
        Prefix: &str,
        Parked: &mut BTreeSet<String>,
        Scheduled: &mut BTreeSet<String>,
    ) -> Result<Option<Instant>> {
        let Now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|Error| Fault::New("Workflow.Clock", Error.to_string()))?
            .as_millis() as u64;
        let mut Next = None;
        for Wait in self.Journal.Waits().await? {
            if !matches!(Wait.State.as_str(), "Waiting" | "Ready") {
                continue;
            }
            let Local = if Prefix.is_empty() {
                Wait.StepPath.as_str()
            } else {
                let Some(Local) = Wait.StepPath.strip_prefix(&format!("{Prefix}/")) else {
                    continue;
                };
                Local
            }
            .split('/')
            .next()
            .ok_or_else(|| Fault::New("Workflow.Checkpoint", "Wait path is empty"))?;
            if !Parked.contains(Local) {
                continue;
            }
            let Wake = Wait
                .WakeUnixMs
                // A wait that schedules no wake-up is due at its deadline.
                .unwrap_or(Wait.DeadlineUnixMs)
                .min(Wait.DeadlineUnixMs);
            if Wait.State == "Ready" || Wake <= Now {
                Parked.remove(Local);
                Scheduled.remove(Local);
            } else {
                Next = Some(Next.map_or(Wake, |Value: u64| Value.min(Wake)));
            }
        }
        Ok(Next.map(|Wake| {
            Instant::now() + std::time::Duration::from_millis(Wake.saturating_sub(Now))
        }))
    }
}
