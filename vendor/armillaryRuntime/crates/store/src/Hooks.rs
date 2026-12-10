//! What hooks decided: Session events, and the notice on an approval a hook asked for.
use super::*;
use ArmillaryProtocol::{HookNotice, HookRecord};

/// The hook that asked for an approval; absent for one the Recipe requires.
pub(crate) fn rowNotice(row: &SqliteRow) -> Result<Option<HookNotice>> {
    row.try_get::<Option<String>, _>("Hook")
        .map_err(database)?
        .map(|body| decode(&body))
        .transpose()
}

impl Store {
    /// Records a hook's decision or failure. `run` is the main Run it belongs
    /// to; a sub-agent or workflow is named only by the record's `executionId`.
    pub async fn recordHook(
        &self,
        session: &str,
        run: Option<&str>,
        record: &HookRecord,
    ) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            run,
            run.and(record.callId.as_deref()),
            "extension.hook",
            json!(record),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
