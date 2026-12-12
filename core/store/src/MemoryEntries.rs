//! Memory entries: short facts written into an archive as sources, by a model
//! through `MemoryWrite` or by an operator from the console.
use super::*;
use crate::MemoryArchive::{AuthorizeCurrent, DeleteTransaction, Head, WriteTransaction};
use ArmillaryServerPorts::{Memory, MemoryArchiveAccess};

/// Who wrote an entry: the Session, Run and call of a model's write, and the
/// Recipe whose Agent made it.
pub struct EntryOrigin<'a> {
    pub SessionId: &'a str,
    pub RunId: &'a str,
    pub CallId: &'a str,
    pub Agent: Option<&'a str>,
}

fn Stale() -> Fault {
    Fault::New(
        "Memory.RevisionConflict",
        "The entry changed or was deleted; search memory for its current revision",
    )
}

/// The version an earlier operation `OperationId` stored or found, if any.
async fn Done(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemorySpaceIdentity,
    OperationId: &str,
) -> Result<Option<MemorySourceRef>> {
    let Body: Option<String> = sqlx::query_scalar(
        "SELECT v.Body FROM MemorySourceReceipts r
         JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision)
         WHERE r.Authority=? AND r.SpaceId=? AND r.OperationId=?",
    )
    .bind(&Space.Authority)
    .bind(&Space.SpaceId)
    .bind(OperationId)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(Body
        .map(|Encoded| Decode::<MemorySourceVersion>(&Encoded))
        .transpose()?
        .map(|Version| Version.Source))
}

async fn AddProvenance(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemorySpaceIdentity,
    SourceId: &str,
    Provenance: &MemorySourceProvenance,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO MemorySourceProvenances(Authority,SpaceId,SourceId,Provenance) VALUES(?,?,?,?)
         ON CONFLICT DO NOTHING",
    )
    .bind(&Space.Authority)
    .bind(&Space.SpaceId)
    .bind(SourceId)
    .bind(Encode(Provenance)?)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(())
}

impl Store {
    /// Writes `Entry` into `Archive` under `OperationId`, deleting the entry it
    /// replaces in the same transaction. The same text keeps one source and
    /// gains a provenance; repeating an operation returns what it did.
    pub async fn WriteMemoryEntry(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        OperationId: &str,
        Entry: &MemoryEntryWrite,
        Origin: Option<EntryOrigin<'_>>,
    ) -> Result<MemoryEntryResult> {
        Memory::ValidateEntry(&Entry.Content)?;
        let Space = &Archive.Identity;
        let Replacing = format!("{OperationId}:replace");
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        if let Some(Written) = Done(&mut Transaction, Space, OperationId).await? {
            let Replaced = Done(&mut Transaction, Space, &Replacing).await?;
            return Ok(MemoryEntryResult {
                Entry: Written,
                Replaced,
            });
        }
        let SourceId = Memory::EntryId(&Entry.Content);
        let Provenance = MemorySourceProvenance {
            Web: None,
            Agent: Origin
                .as_ref()
                .and_then(|Origin| Origin.Agent.map(Into::into)),
            Execution: None,
            Kind: MemorySourceKind::CuratedNote,
            RecordId: SourceId.clone(),
            SessionId: Origin.as_ref().map(|Origin| Origin.SessionId.into()),
            RunId: Origin.as_ref().map(|Origin| Origin.RunId.into()),
            CallId: Origin.as_ref().map(|Origin| Origin.CallId.into()),
            Origin: None,
            BlockIndex: None,
        };
        let Replaced = match &Entry.Replaces {
            Some(Replace) if Replace.Entry != SourceId => {
                let Current = Head(&mut Transaction, Space, &Replace.Entry).await?;
                if !Memory::IsEntry(&Replace.Entry)
                    || Current.as_ref().is_none_or(|Current| {
                        Current.State != MemorySourceState::Active
                            || Current.Source.Revision != Replace.ExpectedRevision
                    })
                {
                    return Err(Stale());
                }
                Some(
                    DeleteTransaction(
                        &mut Transaction,
                        Archive,
                        Workspace,
                        &MemorySourceDelete {
                            OperationId: Replacing,
                            SourceId: Replace.Entry.clone(),
                            ExpectedRevision: Replace.ExpectedRevision,
                        },
                    )
                    .await?
                    .Source,
                )
            }
            _ => None,
        };
        let Existing = Head(&mut Transaction, Space, &SourceId).await?;
        let Written = match Existing {
            Some(Current) if Current.State == MemorySourceState::Active => {
                // The same fact again: one source, one more provenance, and a
                // receipt so a retry finds it.
                sqlx::query(
                    "INSERT INTO MemorySourceReceipts(Authority,SpaceId,OperationId,RequestHash,SourceId,Revision) VALUES(?,?,?,?,?,?)",
                )
                .bind(&Space.Authority)
                .bind(&Space.SpaceId)
                .bind(OperationId)
                .bind(Digest(OperationId.as_bytes()))
                .bind(&SourceId)
                .bind(Current.Source.Revision as i64)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
                Current.Source
            }
            Existing => {
                WriteTransaction(
                    &mut Transaction,
                    Archive,
                    Workspace,
                    &MemorySourceWrite {
                        OperationId: OperationId.into(),
                        SourceId: SourceId.clone(),
                        ExpectedRevision: Existing.map_or(0, |Version| Version.Source.Revision),
                        Actor: if Origin.is_some() {
                            MemorySourceActor::Derived
                        } else {
                            MemorySourceActor::User
                        },
                        Provenance: Provenance.clone(),
                        MediaType: "text/plain".into(),
                        Content: Entry.Content.clone(),
                    },
                )
                .await?
                .Source
            }
        };
        AddProvenance(&mut Transaction, Space, &SourceId, &Provenance).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(MemoryEntryResult {
            Entry: Written,
            Replaced,
        })
    }

    /// Deletes the entry `Entry` at `Revision`.
    pub async fn ForgetMemoryEntry(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        OperationId: &str,
        Entry: &str,
        Revision: u64,
    ) -> Result<MemorySourceRef> {
        if !Memory::IsEntry(Entry) {
            return Err(MemoryArchiveAccess::Invalid(
                "Only memory entries are forgotten",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        if let Some(Done) = Done(&mut Transaction, &Archive.Identity, OperationId).await? {
            return Ok(Done);
        }
        let Current = Head(&mut Transaction, &Archive.Identity, Entry).await?;
        if Current.is_none_or(|Current| {
            Current.State != MemorySourceState::Active || Current.Source.Revision != Revision
        }) {
            return Err(Stale());
        }
        let Deleted = DeleteTransaction(
            &mut Transaction,
            Archive,
            Workspace,
            &MemorySourceDelete {
                OperationId: OperationId.into(),
                SourceId: Entry.into(),
                ExpectedRevision: Revision,
            },
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Deleted.Source)
    }
}

/// Removes document memory from configurations and saved Session snapshots:
/// Recipe memory policies, resolved memory spaces and frozen recall indexes.
pub(super) async fn RemoveDocumentMemory(
    Transaction: &mut Transaction<'_, Sqlite>,
) -> sqlx::Result<()> {
    fn Strip(Value: &mut serde_json::Value) -> bool {
        let mut Changed = false;
        match Value {
            serde_json::Value::Object(Fields) => {
                Changed |= Fields.remove("MemorySpaces").is_some();
                Changed |= Fields.remove("MemoryContext").is_some();
                if Fields
                    .get("Memory")
                    .is_some_and(|Policy| Policy.get("IndexMaxLines").is_some())
                {
                    Changed |= Fields.remove("Memory").is_some();
                }
                for Key in ["AllowedTools", "RequireApproval", "Tools"] {
                    if let Some(serde_json::Value::Array(Names)) = Fields.get_mut(Key) {
                        let Before = Names.len();
                        Names.retain(|Name| {
                            !matches!(Name.as_str(), Some("MemoryList" | "MemoryRead"))
                        });
                        Changed |= Names.len() != Before;
                    }
                }
                for Child in Fields.values_mut() {
                    Changed |= Strip(Child);
                }
            }
            serde_json::Value::Array(Items) => {
                for Child in Items {
                    Changed |= Strip(Child);
                }
            }
            _ => {}
        }
        Changed
    }
    for (Table, Column) in [
        ("Configs", "Body"),
        ("Sessions", "Snapshot"),
        ("Runs", "Snapshot"),
        ("Agents", "Snapshot"),
        ("AgentApprovalTurns", "Snapshot"),
        ("RunApprovalTurns", "Snapshot"),
        ("Checkpoints", "Snapshot"),
        ("MemoryPrivateBindings", "Snapshot"),
    ] {
        let Rows = sqlx::query(&format!(
            "SELECT rowid AS Row,{Column} AS Value FROM {Table} WHERE {Column} LIKE '%\"MemorySpaces\"%' OR {Column} LIKE '%\"MemoryContext\"%' OR {Column} LIKE '%\"IndexMaxLines\"%' OR {Column} LIKE '%\"MemoryList\"%' OR {Column} LIKE '%\"MemoryRead\"%'"
        ))
        .fetch_all(&mut **Transaction)
        .await?;
        for Row in Rows {
            let Ok(mut Value) = serde_json::from_str::<serde_json::Value>(Row.get("Value")) else {
                continue;
            };
            if Strip(&mut Value) {
                sqlx::query(&format!("UPDATE {Table} SET {Column}=? WHERE rowid=?"))
                    .bind(Value.to_string())
                    .bind(Row.get::<i64, _>("Row"))
                    .execute(&mut **Transaction)
                    .await?;
            }
        }
    }
    Ok(())
}
