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

/// The current time as entry states record it.
fn Now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Records the kind and tools of a written entry. Text already stored keeps
/// its state; a new or rewritten entry starts with no verifications.
async fn PutState(
    Connection: &mut sqlx::SqliteConnection,
    Space: &MemorySpaceIdentity,
    SourceId: &str,
    Entry: &MemoryEntryWrite,
    Kept: bool,
) -> Result<()> {
    let Kind = match Entry.Kind {
        Some(MemoryEntryKind::Lesson) => "Lesson",
        _ => "Fact",
    };
    let Tools = Entry
        .Tools
        .as_ref()
        .filter(|Tools| !Tools.is_empty())
        .map(Encode)
        .transpose()?;
    sqlx::query(if Kept {
        "INSERT OR IGNORE INTO MemoryEntryStates(Authority,SpaceId,SourceId,Kind,Tools,CreatedAt) VALUES(?,?,?,?,?,?)"
    } else {
        "INSERT OR REPLACE INTO MemoryEntryStates(Authority,SpaceId,SourceId,Kind,Tools,CreatedAt) VALUES(?,?,?,?,?,?)"
    })
    .bind(&Space.Authority)
    .bind(&Space.SpaceId)
    .bind(SourceId)
    .bind(Kind)
    .bind(Tools)
    .bind(Now())
    .execute(&mut *Connection)
    .await
    .map_err(Database)?;
    Ok(())
}

/// The state of each entry in `Ids` that has one.
pub(crate) async fn States(
    Connection: &mut sqlx::SqliteConnection,
    Space: &MemorySpaceIdentity,
    Ids: &[String],
) -> Result<BTreeMap<String, MemoryEntryState>> {
    let mut States = BTreeMap::new();
    for Id in Ids.iter().filter(|Id| Memory::IsEntry(Id)) {
        let Row = sqlx::query(
            "SELECT Kind,Tools,CreatedAt,VerifiedAt,Held,Failed FROM MemoryEntryStates WHERE Authority=? AND SpaceId=? AND SourceId=?",
        )
        .bind(&Space.Authority)
        .bind(&Space.SpaceId)
        .bind(Id)
        .fetch_optional(&mut *Connection)
        .await
        .map_err(Database)?;
        if let Some(Row) = Row {
            States.insert(Id.clone(), StateOf(&Row)?);
        }
    }
    Ok(States)
}

fn StateOf(Row: &sqlx::sqlite::SqliteRow) -> Result<MemoryEntryState> {
    let Held = Row.get::<i64, _>("Held") as u64;
    let Failed = Row.get::<i64, _>("Failed") as u64;
    Ok(MemoryEntryState {
        Kind: if Row.get::<String, _>("Kind") == "Lesson" {
            MemoryEntryKind::Lesson
        } else {
            MemoryEntryKind::Fact
        },
        Tools: Row
            .get::<Option<String>, _>("Tools")
            .map(|Tools| Decode(&Tools))
            .transpose()?,
        CreatedAt: Row.get("CreatedAt"),
        VerifiedAt: Row.get("VerifiedAt"),
        Held,
        Failed,
        Review: Failed > 0 && Failed >= Held,
    })
}

/// Who verified an entry: the Session and Run of the call.
pub struct VerifyOrigin<'a> {
    pub SessionId: &'a str,
    pub RunId: &'a str,
}

impl Store {
    /// The state of each entry of `Archive` in `Ids` that has one.
    pub async fn MemoryEntryStates(
        &self,
        Archive: &MemoryArchiveDefinition,
        Ids: &[String],
    ) -> Result<BTreeMap<String, MemoryEntryState>> {
        let mut Connection = self.Pool.acquire().await.map_err(Database)?;
        States(&mut Connection, &Archive.Identity, Ids).await
    }

    /// Active lessons of `Archive` that name one of `Tools`, newest first.
    pub async fn MemoryLessonsFor(
        &self,
        Archive: &MemoryArchiveDefinition,
        Tools: &[String],
        Limit: u64,
    ) -> Result<Vec<String>> {
        if Tools.is_empty() {
            return Ok(vec![]);
        }
        sqlx::query_scalar(
            "SELECT s.SourceId FROM MemoryEntryStates s JOIN MemorySourceHeads h USING(Authority,SpaceId,SourceId)
             WHERE s.Authority=? AND s.SpaceId=? AND s.Kind='Lesson' AND h.Deleted=0
               AND EXISTS(SELECT 1 FROM json_each(s.Tools) t WHERE t.value IN (SELECT value FROM json_each(?)))
             ORDER BY s.CreatedAt DESC LIMIT ?",
        )
        .bind(&Archive.Identity.Authority)
        .bind(&Archive.Identity.SpaceId)
        .bind(Encode(&Tools)?)
        .bind(Limit as i64)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)
    }

    /// Records that `Entry` held or failed under `OperationId`; repeating the
    /// operation returns the state without counting it twice.
    pub async fn VerifyMemoryEntry(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        OperationId: &str,
        Input: &MemoryVerifyInput,
        Origin: Option<VerifyOrigin<'_>>,
    ) -> Result<MemoryEntryState> {
        let Entry = Input.Entry.as_str();
        if !Memory::IsEntry(Entry) {
            return Err(MemoryArchiveAccess::Invalid(
                "Only memory entries are verified",
            ));
        }
        let Space = &Archive.Identity;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        if Head(&mut Transaction, Space, Entry)
            .await?
            .is_none_or(|Current| Current.State != MemorySourceState::Active)
        {
            return Err(Stale());
        }
        let At = Now();
        let Recorded = sqlx::query(
            "INSERT OR IGNORE INTO MemoryEntryVerifications(Authority,SpaceId,SourceId,OperationId,Held,Note,SessionId,RunId,At) VALUES(?,?,?,?,?,?,?,?,?)",
        )
        .bind(&Space.Authority)
        .bind(&Space.SpaceId)
        .bind(Entry)
        .bind(OperationId)
        .bind(Input.Held)
        .bind(Input.Note.as_deref())
        .bind(Origin.as_ref().map(|Origin| Origin.SessionId))
        .bind(Origin.as_ref().map(|Origin| Origin.RunId))
        .bind(&At)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?
        .rows_affected()
            == 1;
        if Recorded {
            sqlx::query(
                "INSERT OR IGNORE INTO MemoryEntryStates(Authority,SpaceId,SourceId,Kind,CreatedAt) VALUES(?,?,?,'Fact',?)",
            )
            .bind(&Space.Authority)
            .bind(&Space.SpaceId)
            .bind(Entry)
            .bind(&At)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
            sqlx::query(if Input.Held {
                "UPDATE MemoryEntryStates SET Held=Held+1,VerifiedAt=? WHERE Authority=? AND SpaceId=? AND SourceId=?"
            } else {
                "UPDATE MemoryEntryStates SET Failed=Failed+1 WHERE ?1 IS NOT NULL AND Authority=?2 AND SpaceId=?3 AND SourceId=?4"
            })
            .bind(&At)
            .bind(&Space.Authority)
            .bind(&Space.SpaceId)
            .bind(Entry)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        }
        let State = States(&mut Transaction, Space, &[Entry.to_owned()])
            .await?
            .remove(Entry)
            .ok_or_else(Stale)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(State)
    }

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
            let State = States(
                &mut Transaction,
                Space,
                std::slice::from_ref(&Written.SourceId),
            )
            .await?
            .remove(&Written.SourceId);
            return Ok(MemoryEntryResult {
                Entry: Written,
                Replaced,
                State,
                Similar: None,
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
        let Kept = Existing
            .as_ref()
            .is_some_and(|Current| Current.State == MemorySourceState::Active);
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
        PutState(&mut Transaction, Space, &SourceId, Entry, Kept).await?;
        let State = States(&mut Transaction, Space, std::slice::from_ref(&SourceId))
            .await?
            .remove(&SourceId);
        Transaction.Commit().await.map_err(Database)?;
        Ok(MemoryEntryResult {
            Entry: Written,
            Replaced,
            State,
            Similar: None,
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
