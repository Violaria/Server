use super::*;

impl Runner {
    /// Read after a notification, node completion or the saved earliest wake time.
    /// This coordinator owns one timer; waiting leaves own no task or permit.
    pub(super) async fn wakeParked(
        &self,
        prefix: &str,
        parked: &mut BTreeSet<String>,
        scheduled: &mut BTreeSet<String>,
    ) -> Result<Option<Instant>> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| Fault::new("workflow.clock", error.to_string()))?
            .as_millis() as u64;
        let mut next = None;
        for wait in self.journal.waits().await? {
            if !matches!(wait.state.as_str(), "waiting" | "ready") {
                continue;
            }
            let local = if prefix.is_empty() {
                wait.stepPath.as_str()
            } else {
                let Some(local) = wait.stepPath.strip_prefix(&format!("{prefix}/")) else {
                    continue;
                };
                local
            }
            .split('/')
            .next()
            .ok_or_else(|| Fault::new("workflow.checkpoint", "Wait path is empty"))?;
            if !parked.contains(local) {
                continue;
            }
            let wake = wait
                .wakeUnixMs
                // A wait that schedules no wake-up is due at its deadline.
                .unwrap_or(wait.deadlineUnixMs)
                .min(wait.deadlineUnixMs);
            if wait.state == "ready" || wake <= now {
                parked.remove(local);
                scheduled.remove(local);
            } else {
                next = Some(next.map_or(wake, |value: u64| value.min(wake)));
            }
        }
        Ok(next.map(|wake| {
            Instant::now() + std::time::Duration::from_millis(wake.saturating_sub(now))
        }))
    }
}
