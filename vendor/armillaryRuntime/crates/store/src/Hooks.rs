//! What hooks decided: Session events, and the notice on an approval a hook asked for.
use super::*;
use ArmillaryProtocol::{HookNotice, HookRecord};

/// The hook that asked for an approval; absent for one the Recipe requires.
pub(crate) fn RowNotice(Row: &SqliteRow) -> Result<Option<HookNotice>> {
    Row.try_get::<Option<String>, _>("Hook")
        .map_err(Database)?
        .map(|Body| Decode(&Body))
        .transpose()
}

impl Store {
    /// Records a hook's decision or failure. `run` is the main Run it belongs
    /// to; a sub-agent or workflow is named only by the record's `executionId`.
    pub async fn RecordHook(
        &self,
        Session: &str,
        Run: Option<&str>,
        Record: &HookRecord,
    ) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            Run,
            Run.and(Record.CallId.as_deref()),
            "Extension.Hook",
            json!(Record),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
