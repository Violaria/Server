//! Bilateral grant metadata and source-side signed manifests. Source text is never
//! copied into the federation journal; manifests hydrate authorized archive refs.
use super::*;
use ArmillaryServerPorts::MemoryFederation as federation;

const MaxGrants: i64 = 128;
const MaxPackets: i64 = 4096;
const MaxMetadataBytes: i64 = 64 * 1024 * 1024;

fn Conflict(Message: &str) -> Fault {
    Fault::New("Memory.GrantConflict", Message)
}
async fn SigningKey(Transaction: &mut Transaction<'_, Sqlite>, Authority: &str) -> Result<Vec<u8>> {
    if let Some(Row) =
        sqlx::query("SELECT Authority,Key FROM MemorySigningIdentity WHERE Singleton=1")
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
    {
        if Row.get::<&str, _>("Authority") != Authority {
            return Err(Fault::New(
                "Memory.SigningKey",
                "Signing identity belongs to another Host",
            ));
        }
        return Ok(Row.get("Key"));
    }
    let Key = federation::GenerateKey()?;
    sqlx::query("INSERT INTO MemorySigningIdentity(Singleton,Authority,Key) VALUES(1,?,?)")
        .bind(Authority)
        .bind(&Key)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(Key)
}
fn View(Row: &SqliteRow) -> Result<MemoryFederationGrantView> {
    let mut View: MemoryFederationGrantView = Decode(Row.get("Body"))?;
    View.State = Row.get("State");
    View.Revision = Row.get::<i64, _>("Revision") as u64;
    View.LatestSequence = Row.get::<i64, _>("LatestSequence") as u64;
    View.RunId = Row.get("RunId");
    Ok(View)
}
async fn GrantRow(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
    Workspace: &str,
    Id: &str,
) -> Result<SqliteRow> {
    sqlx::query("SELECT * FROM MemoryFederationGrants WHERE Id=? AND Authority=? AND SpaceId=? AND WorkspaceId=?")
        .bind(Id).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Workspace).fetch_optional(&mut **Transaction).await.map_err(Database)?
        .ok_or_else(||Fault::New("Memory.GrantNotFound","Grant is outside this archive and workspace"))
}
async fn CheckPacketQuota(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
    Bytes: usize,
) -> Result<()> {
    let Row=sqlx::query("SELECT count(*) AS Count,coalesce(sum(length(CAST(p.Body AS BLOB))),0) AS Bytes FROM MemoryFederationPackets p JOIN MemoryFederationGrants g ON g.Id=p.GrantId WHERE g.Authority=? AND g.SpaceId=?")
        .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Row.get::<i64, _>("Count") >= MaxPackets
        || Row.get::<i64, _>("Bytes").saturating_add(Bytes as i64) > MaxMetadataBytes
    {
        return Err(Fault::New(
            "Memory.Quota",
            "Federation receipt/metadata quota exceeded",
        ));
    }
    Ok(())
}
#[derive(serde::Serialize, serde::Deserialize)]
struct ExportManifest {
    Header: MemoryTransferPayload,
    Versions: Vec<MemorySourceVersion>,
}
async fn Hydrate(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
    Workspace: &str,
    Plan: ExportManifest,
) -> Result<MemoryTransferPayload> {
    let mut Payload = Plan.Header;
    for Version in Plan.Versions {
        let Head =
            MemoryArchive::Head(Transaction, &Archive.Identity, &Version.Source.SourceId).await?;
        if Head.as_ref() != Some(&Version) {
            return Err(Fault::New(
                "Memory.ExportChanged",
                "Exported original changed; submit a new refresh operation",
            ));
        }
        Payload
            .Records
            .push(if Version.State == MemorySourceState::Deleted {
                MemoryTransferRecord::Deleted(MemoryDeletedTransferRecord {
                    Kind: "Deleted".into(),
                    Source: Version.Source,
                })
            } else {
                let Document = MemoryArchive::ReadTransaction(
                    Transaction,
                    Archive,
                    Workspace,
                    &Version.Source,
                )
                .await?
                .ok_or_else(|| {
                    Fault::New(
                        "Memory.ExportChanged",
                        "Exported original is no longer readable",
                    )
                })?;
                MemoryTransferRecord::Active(MemoryActiveTransferRecord {
                    Kind: "Active".into(),
                    Document,
                })
            });
    }
    Ok(Payload)
}

impl Store {
    pub async fn MemoryFederationIdentity(
        &self,
        Authority: &str,
    ) -> Result<MemoryFederationIdentity> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Result =
            federation::Identity(Authority, &SigningKey(&mut Transaction, Authority).await?)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn CreateMemoryGrant(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Request: &MemoryFederationGrantRequest,
        Now: u64,
    ) -> Result<MemoryFederationGrantView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Local = federation::Identity(
            &Archive.Identity.Authority,
            &SigningKey(&mut Transaction, &Archive.Identity.Authority).await?,
        )?;
        federation::ValidateGrant(Archive, &Local, Request, Now)?;
        let Hash = ArmillaryServerPorts::StableJson::Digest(&json!([Archive, Workspace, Request]));
        let Old=sqlx::query("SELECT * FROM MemoryFederationGrants WHERE Authority=? AND SpaceId=? AND WorkspaceId=? AND OperationId=?")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Workspace).bind(&Request.OperationId).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        if let Some(Old) = Old {
            if Old.get::<String, _>("RequestHash") != Hash {
                return Err(Conflict("Grant operation was used with another definition"));
            }
            return View(&Old);
        }
        let Count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM MemoryFederationGrants WHERE Authority=? AND SpaceId=?",
        )
        .bind(&Archive.Identity.Authority)
        .bind(&Archive.Identity.SpaceId)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Count >= MaxGrants {
            return Err(Fault::New(
                "Memory.Quota",
                "Archive federation grant limit reached",
            ));
        }
        let Session = if Request.Kind == "Receive" && Request.Mode == "Transient" {
            Request.SessionId.as_deref()
        } else {
            None
        };
        if let Some(Session) = Session {
            let Live:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions s WHERE Id=? AND WorkspaceId=? AND State='Active' AND NOT EXISTS(SELECT 1 FROM Runs r WHERE r.SessionId=s.Id AND r.IdemKey=?))")
                .bind(Session).bind(Workspace).bind(&Request.SubmissionKey).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if !Live {
                return Err(Fault::New(
                    "Memory.ContributionScope",
                    "Transient grant needs an active owned Session and unused submission key",
                ));
            }
        }
        if Request.Kind == "Export" {
            for Source in &Request.SourceIds {
                if MemoryArchive::Head(&mut Transaction, &Archive.Identity, Source)
                    .await?
                    .is_none()
                {
                    return Err(Fault::New(
                        "Memory.SourceMissing",
                        "Export grant names an unknown original source",
                    ));
                }
            }
        }
        let Result = MemoryFederationGrantView {
            Id: Id(),
            Revision: 1,
            Archive: VersionRef {
                Id: Archive.Id.clone(),
                Revision: Archive.Revision,
            },
            WorkspaceId: Workspace.into(),
            Definition: Request.clone(),
            State: "Active".into(),
            LatestSequence: 0,
            LatestReceipt: None,
            RunId: None,
        };
        sqlx::query("INSERT INTO MemoryFederationGrants(Id,Authority,SpaceId,WorkspaceId,Archive,OperationId,RequestHash,Body,Kind,Mode,State,SessionId,SubmissionKey) VALUES(?,?,?,?,?,?,?,?,?,?,'Active',?,?)")
            .bind(&Result.Id).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Workspace).bind(Encode(Archive)?).bind(&Request.OperationId).bind(Hash).bind(Encode(&Result)?).bind(&Request.Kind).bind(&Request.Mode).bind(Session).bind(Session.and(Request.SubmissionKey.as_deref())).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn MemoryGrant(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Id: &str,
    ) -> Result<MemoryFederationGrantView> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        View(&GrantRow(&mut Transaction, Archive, Workspace, Id).await?)
    }
    pub async fn MemoryGrants(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
    ) -> Result<MemoryFederationGrantList> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Rows=sqlx::query("SELECT * FROM MemoryFederationGrants WHERE Authority=? AND SpaceId=? AND WorkspaceId=? ORDER BY rowid DESC LIMIT ?")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Workspace).bind(crate::Limits::HistoryPage as i64 + 1).fetch_all(&mut *Transaction).await.map_err(Database)?;
        Ok(MemoryFederationGrantList {
            Space: Archive.Identity.clone(),
            Items: Rows
                .iter()
                .take(crate::Limits::HistoryPage)
                .map(View)
                .collect::<Result<_>>()?,
            Truncated: Rows.len() > crate::Limits::HistoryPage,
        })
    }
    pub async fn ExportMemoryPacket(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        GrantId: &str,
        Operation: &str,
        Now: u64,
    ) -> Result<MemorySignedTransfer> {
        ValidateDocument("MemoryExportOperation",&json!({"Archive":{"Id":Archive.Id,"Revision":Archive.Revision},"WorkspaceId":Workspace,"GrantId":GrantId,"OperationId":Operation})).map_err(|_|Conflict("Invalid export operation"))?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = GrantRow(&mut Transaction, Archive, Workspace, GrantId).await?;
        let mut Grant = View(&Row)?;
        if Grant.Definition.Kind != "Export" {
            return Err(Conflict("A receiving grant cannot export originals"));
        }
        let Authorization =
            MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await;
        // Only an explicit revocation or the loss of workspace access withdraws
        // a grant. Expiry depends on the clock, so it refuses this export and
        // leaves the grant and its packet sequence untouched.
        let Revoked = Grant.State == "Revoked"
            || matches!(&Authorization,Err(Error) if Error.Code=="Memory.Workspace");
        if !Revoked {
            Authorization?;
            if Grant.Definition.ExpiresAtUnixMs <= Now {
                return Err(Fault::New(
                    "Memory.GrantExpired",
                    "Export grant expired; no further packets are issued",
                ));
            }
        }
        let Existing = if Revoked {
            sqlx::query("SELECT Body,PacketDigest FROM MemoryFederationPackets WHERE GrantId=? AND json_extract(Body,'$.Header.State')='Revoked' ORDER BY Sequence DESC LIMIT 1").bind(GrantId).fetch_optional(&mut **Transaction).await.map_err(Database)?
        } else {
            None
        };
        let Existing = match Existing { Some(Row)=>Some(Row), None=>sqlx::query("SELECT Body,PacketDigest FROM MemoryFederationPackets WHERE GrantId=? AND OperationId=?").bind(GrantId).bind(Operation).fetch_optional(&mut **Transaction).await.map_err(Database)? };
        if let Some(Row) = Existing {
            let Plan: ExportManifest = Decode(Row.get("Body"))?;
            if Revoked && Plan.Header.State != "Revoked" {
                return Err(Fault::New(
                    "Memory.ExportChanged",
                    "Export grant was revoked; submit a new withdrawal operation",
                ));
            }
            if Plan.Header.State == "Active" && Plan.Header.ExpiresAtUnixMs <= Now {
                return Err(Fault::New(
                    "Memory.GrantExpired",
                    "Export packet expired; submit a new refresh operation",
                ));
            }
            let Payload = Hydrate(&mut Transaction, Archive, Workspace, Plan).await?;
            let Packet = federation::Sign(
                &Archive.Identity.Authority,
                &SigningKey(&mut Transaction, &Archive.Identity.Authority).await?,
                Payload,
            )?;
            if ArmillaryServerPorts::StableJson::Digest(&json!(Packet))
                != Row.get::<String, _>("PacketDigest")
            {
                return Err(Conflict(
                    "Export manifest does not reproduce its signed packet",
                ));
            }
            return Ok(Packet);
        }
        Grant.LatestSequence = Grant
            .LatestSequence
            .checked_add(1)
            .filter(|Next| *Next <= ArmillaryServerPorts::Limits::ExactInteger)
            .ok_or_else(|| Conflict("Export sequence exhausted"))?;
        let Expires = Now.saturating_add(Grant.Definition.LeaseSeconds * 1000);
        let mut Plan = ExportManifest {
            Header: MemoryTransferPayload {
                Version: "1".into(),
                ExportId: Grant.Id.clone(),
                GrantId: Grant
                    .Definition
                    .DestinationGrantId
                    .clone()
                    .expect("validated export"),
                SourceSpace: Grant.Definition.SourceSpace.clone(),
                DestinationSpace: Grant.Definition.DestinationSpace.clone(),
                Mode: Grant.Definition.Mode.clone(),
                SessionId: Grant.Definition.SessionId.clone(),
                SubmissionKey: Grant.Definition.SubmissionKey.clone(),
                Disconnect: Grant.Definition.Disconnect.clone(),
                Sequence: Grant.LatestSequence,
                IssuedAtUnixMs: Now,
                ExpiresAtUnixMs: if Revoked {
                    Expires
                } else {
                    Expires.min(Grant.Definition.ExpiresAtUnixMs)
                },
                State: if Revoked { "Revoked" } else { "Active" }.into(),
                Records: vec![],
            },
            Versions: vec![],
        };
        if !Revoked {
            for Source in &Grant.Definition.SourceIds {
                Plan.Versions.push(
                    MemoryArchive::Head(&mut Transaction, &Archive.Identity, Source)
                        .await?
                        .ok_or_else(|| Conflict("Granted source metadata disappeared"))?,
                );
            }
        }
        if Plan
            .Versions
            .iter()
            .try_fold(0u64, |Total, Record| Total.checked_add(Record.Bytes))
            .is_none_or(|Bytes| Bytes > Grant.Definition.MaxBytes)
        {
            return Err(Fault::New(
                "Memory.Quota",
                "Granted sources exceed export byte limit",
            ));
        }
        let Manifest = Encode(&Plan)?;
        if !Revoked {
            CheckPacketQuota(&mut Transaction, Archive, Manifest.len()).await?;
        }
        let Payload = Hydrate(&mut Transaction, Archive, Workspace, Plan).await?;
        let Bytes: usize = Payload
            .Records
            .iter()
            .map(|Record| match Record {
                MemoryTransferRecord::Active(Record) => Record.Document.Content.len(),
                _ => 0,
            })
            .sum();
        if Bytes as u64 > Grant.Definition.MaxBytes {
            return Err(Fault::New(
                "Memory.Quota",
                "Granted sources exceed export byte limit",
            ));
        }
        let Packet = federation::Sign(
            &Archive.Identity.Authority,
            &SigningKey(&mut Transaction, &Archive.Identity.Authority).await?,
            Payload,
        )?;
        sqlx::query("INSERT INTO MemoryFederationPackets(GrantId,Sequence,OperationId,PacketDigest,Body) VALUES(?,?,?,?,?)")
            .bind(GrantId).bind(Grant.LatestSequence as i64).bind(Operation).bind(ArmillaryServerPorts::StableJson::Digest(&json!(Packet))).bind(Manifest).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("UPDATE MemoryFederationGrants SET LatestSequence=?,State=?,Revision=Revision+1 WHERE Id=?")
            .bind(Grant.LatestSequence as i64).bind(if Revoked{"Revoked"}else{"Active"}).bind(GrantId).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Packet)
    }
}

pub(super) fn NowMs() -> u64 {
    let Now: chrono::DateTime<chrono::Utc> = std::time::SystemTime::now().into();
    Now.timestamp_millis().max(0) as u64
}

/// Imported archive bytes remain subject to their explicit disconnect policy.
/// Administrative inventory metadata may still show the source and its receipt.
pub(super) async fn SourceUsable(
    Transaction: &mut Transaction<'_, Sqlite>,
    Source: &MemorySourceRef,
) -> Result<bool> {
    let Row=sqlx::query("SELECT g.*,m.Withdrawn FROM MemoryFederationSources m JOIN MemoryFederationGrants g ON g.Id=m.GrantId WHERE m.Authority=? AND m.SpaceId=? AND m.SourceId=?")
        .bind(&Source.Space.Authority).bind(&Source.Space.SpaceId).bind(&Source.SourceId).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    let Some(Row) = Row else {
        return Ok(true);
    };
    let Grant = View(&Row)?;
    if Row.get::<i64, _>("Withdrawn") != 0
        || Grant.State == "Revoked"
        || Grant.State == "Unavailable"
    {
        return Ok(false);
    }
    let Archive: MemoryArchiveDefinition = Decode(Row.get("Archive"))?;
    MemoryArchive::AuthorizeCurrent(Transaction, &Archive, &Grant.WorkspaceId).await?;
    let Valid = Grant.LatestReceipt.as_ref().is_some_and(|Receipt| {
        Receipt.State == "Ready"
            && (Grant.Definition.Disconnect == "Retain" || Receipt.ExpiresAtUnixMs > NowMs())
    });
    if !Valid && Grant.Definition.Disconnect == "Error" {
        return Err(Fault::New(
            "Memory.Disconnected",
            "Transferred source requires a current signed lease",
        ));
    }
    Ok(Valid)
}

async fn SaveGrant(
    Transaction: &mut Transaction<'_, Sqlite>,
    Grant: &mut MemoryFederationGrantView,
) -> Result<()> {
    Grant.Revision = Grant
        .Revision
        .checked_add(1)
        .filter(|Next| *Next <= ArmillaryServerPorts::Limits::ExactInteger)
        .ok_or_else(|| Conflict("Grant revision exhausted"))?;
    sqlx::query("UPDATE MemoryFederationGrants SET State=?,Revision=?,LatestSequence=?,Body=?,RunId=? WHERE Id=?")
        .bind(&Grant.State).bind(Grant.Revision as i64).bind(Grant.LatestSequence as i64).bind(Encode(Grant)?).bind(&Grant.RunId).bind(&Grant.Id).execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}
async fn WithdrawAll(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
    Grant: &MemoryFederationGrantView,
    Operation: &str,
) -> Result<Vec<MemoryTransferReceiptItem>> {
    let Rows = sqlx::query(
        "SELECT Origin,SourceId FROM MemoryFederationSources WHERE GrantId=? ORDER BY OriginId",
    )
    .bind(&Grant.Id)
    .fetch_all(&mut **Transaction)
    .await
    .map_err(Database)?;
    let mut Items = vec![];
    for Row in Rows {
        let Origin: MemorySourceRef = Decode(Row.get("Origin"))?;
        let SourceId: &str = Row.get("SourceId");
        let Result = MemoryArchive::RetractImportTransaction(
            Transaction,
            Archive,
            &Grant.WorkspaceId,
            SourceId,
            &format!(
                "transfer:{}",
                ArmillaryServerPorts::StableJson::Digest(&json!([Grant.Id, Operation, SourceId]))
            ),
        )
        .await?;
        Items.push(MemoryTransferReceiptItem {
            Origin,
            Source: Result.map(|Value| Value.Source),
            State: "Deleted".into(),
        });
    }
    sqlx::query("UPDATE MemoryFederationSources SET Withdrawn=1 WHERE GrantId=?")
        .bind(&Grant.Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(Items)
}
impl Store {
    /// This deliberately permits revocation after current workspace access was
    /// removed. The exact original grant/workspace is still required, and the
    /// operation can only remove access and source bytes, never disclose them.
    pub async fn RevokeMemoryGrant(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        GrantId: &str,
        Revision: u64,
    ) -> Result<MemoryFederationGrantView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = GrantRow(&mut Transaction, Archive, Workspace, GrantId).await?;
        let mut Grant = View(&Row)?;
        if Grant.State == "Revoked" && Grant.Revision == Revision.saturating_add(1) {
            return Ok(Grant);
        }
        if Grant.Revision != Revision {
            return Err(Conflict("Grant changed before revocation"));
        }
        let Pinned: MemoryArchiveDefinition = Decode(Row.get("Archive"))?;
        if Grant.Definition.Kind == "Receive" {
            let Items = WithdrawAll(&mut Transaction, &Pinned, &Grant, "revoke").await?;
            if let Some(Receipt) = &mut Grant.LatestReceipt {
                Receipt.Items = Items;
            }
        }
        Grant.State = "Revoked".into();
        if let Some(Receipt) = &mut Grant.LatestReceipt {
            Receipt.State = "Revoked".into();
        }
        SaveGrant(&mut Transaction, &mut Grant).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Grant)
    }
    pub async fn ReceiveMemoryPacket(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Packet: &MemorySignedTransfer,
        Now: u64,
    ) -> Result<MemoryTransferReceipt> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = GrantRow(
            &mut Transaction,
            Archive,
            Workspace,
            &Packet.Payload.GrantId,
        )
        .await?;
        let mut Grant = View(&Row)?;
        federation::ValidatePacket(Packet, &Grant, Now)?;
        let Payload = &Packet.Payload;
        // Active packets require live target ACL; withdrawals can remove old
        // copies after that ACL was revoked, using only the pinned grant scope.
        if Payload.State != "Revoked" {
            MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
            if Payload.Mode == "Transient" {
                let State: Option<String> =
                    sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=? AND WorkspaceId=?")
                        .bind(&Payload.SessionId)
                        .bind(Workspace)
                        .fetch_optional(&mut **Transaction)
                        .await
                        .map_err(Database)?;
                if !matches!(State.as_deref(), Some("Active" | "Paused" | "Pausing")) {
                    return Err(Fault::New(
                        "Memory.ContributionScope",
                        "Contribution Session is closing or unavailable",
                    ));
                }
            }
        }
        let Hash = ArmillaryServerPorts::StableJson::Digest(&json!(Packet));
        if Payload.Sequence <= Grant.LatestSequence {
            if Payload.Sequence == Grant.LatestSequence
                && let Some(Saved) = &Grant.LatestReceipt
            {
                if Saved.PacketDigest != Hash {
                    return Err(Conflict("Packet sequence has different signed bytes"));
                }
                let mut Receipt = Saved.clone();
                if matches!(Grant.State.as_str(), "Revoked" | "Unavailable") {
                    Receipt.State = Grant.State.clone();
                }
                return Ok(Receipt);
            }
            return Err(Fault::New(
                "Memory.PacketStale",
                "A newer packet is already accepted",
            ));
        }
        if matches!(Grant.State.as_str(), "Revoked" | "Unavailable") && Payload.State != "Revoked" {
            return Err(Fault::New(
                "Memory.GrantRevoked",
                "Receiving grant no longer accepts source content",
            ));
        }
        if Grant
            .LatestReceipt
            .as_ref()
            .is_some_and(|Receipt| Receipt.ExportId != Payload.ExportId)
        {
            return Err(Conflict(
                "Receiving grant already belongs to another export",
            ));
        }
        let EvidenceDigest = federation::EvidenceDigest(&Payload.Records);
        let ChangedTransient = Grant.Definition.Mode == "Transient"
            && ((Payload
                .Records
                .iter()
                .any(|Record| matches!(Record, MemoryTransferRecord::Deleted(_))))
                || (Grant.RunId.is_some()
                    && Grant
                        .LatestReceipt
                        .as_ref()
                        .is_some_and(|Receipt| Receipt.EvidenceDigest != EvidenceDigest)));
        let Pinned: MemoryArchiveDefinition = Decode(Row.get("Archive"))?;
        let mut Receipt = MemoryTransferReceipt {
            GrantId: Grant.Id.clone(),
            ExportId: Payload.ExportId.clone(),
            Sequence: Payload.Sequence,
            EvidenceDigest,
            PacketDigest: Hash.clone(),
            State: if Payload.State == "Revoked" {
                "Revoked"
            } else if ChangedTransient {
                "Unavailable"
            } else {
                "Ready"
            }
            .into(),
            Mode: Payload.Mode.clone(),
            ExpiresAtUnixMs: Payload.ExpiresAtUnixMs,
            Items: vec![],
        };
        if Payload.State == "Revoked" || ChangedTransient {
            Receipt.Items = WithdrawAll(
                &mut Transaction,
                &Pinned,
                &Grant,
                &Payload.Sequence.to_string(),
            )
            .await?;
        } else {
            for Record in &Payload.Records {
                Receipt.Items.push(
                    ReceiveRecord(&mut Transaction, &Pinned, &Grant, Payload.Sequence, Record)
                        .await?,
                );
            }
        }
        let Body = Encode(&Receipt)?;
        // Terminal withdrawal updates the bounded grant row even when normal
        // receipt storage is full; no sequence of empty withdrawals grows disk.
        if Receipt.State == "Ready" {
            CheckPacketQuota(&mut Transaction, Archive, Body.len()).await?;
            sqlx::query("INSERT INTO MemoryFederationPackets(GrantId,Sequence,PacketDigest,Body) VALUES(?,?,?,?)")
                .bind(&Grant.Id).bind(Payload.Sequence as i64).bind(Hash).bind(Body).execute(&mut **Transaction).await.map_err(Database)?;
        }
        Grant.LatestSequence = Payload.Sequence;
        Grant.State = Receipt.State.clone();
        Grant.LatestReceipt = Some(Receipt.clone());
        SaveGrant(&mut Transaction, &mut Grant).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Receipt)
    }
}
async fn ReceiveRecord(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
    Grant: &MemoryFederationGrantView,
    Sequence: u64,
    Record: &MemoryTransferRecord,
) -> Result<MemoryTransferReceiptItem> {
    let Origin = federation::RecordSource(Record);
    let RecordDigest = ArmillaryServerPorts::StableJson::Digest(&json!(Record));
    let SourceId = federation::DestinationSourceId(&Grant.Id, Origin);
    let Old = sqlx::query("SELECT * FROM MemoryFederationSources WHERE GrantId=? AND OriginId=?")
        .bind(&Grant.Id)
        .bind(&Origin.SourceId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
    let mut Withdrawn = false;
    let mut Same = false;
    if let Some(Old) = Old {
        let Previous: MemorySourceRef = Decode(Old.get("Origin"))?;
        if Origin.Revision < Previous.Revision || Origin.Epoch < Previous.Epoch {
            return Err(Fault::New(
                "Memory.PacketStale",
                "Origin revision or epoch moved backwards",
            ));
        }
        Same = Origin.Revision == Previous.Revision;
        if Same && (Origin != &Previous || Old.get::<String, _>("RecordDigest") != RecordDigest) {
            return Err(Conflict("An immutable origin revision changed"));
        }
        Withdrawn = Old.get::<i64, _>("Withdrawn") != 0;
    }
    Withdrawn |= matches!(Record, MemoryTransferRecord::Deleted(_));
    // Register the exact origin mapping before the shared withdrawal path.
    sqlx::query("INSERT INTO MemoryFederationSources(GrantId,OriginId,Origin,RecordDigest,Authority,SpaceId,SourceId,Withdrawn) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(GrantId,OriginId) DO UPDATE SET Origin=excluded.Origin,RecordDigest=excluded.RecordDigest,Withdrawn=excluded.Withdrawn")
        .bind(&Grant.Id).bind(&Origin.SourceId).bind(Encode(Origin)?).bind(RecordDigest).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(&SourceId).bind(Withdrawn).execute(&mut **Transaction).await.map_err(Database)?;
    let mut Target = None;
    let Operation = format!(
        "transfer:{}",
        ArmillaryServerPorts::StableJson::Digest(&json!([Grant.Id, Sequence, Origin]))
    );
    if Grant.Definition.Mode == "Durable" {
        let Previous = MemoryArchive::Head(Transaction, &Archive.Identity, &SourceId).await?;
        Target = if Withdrawn {
            MemoryArchive::RetractImportTransaction(
                Transaction,
                Archive,
                &Grant.WorkspaceId,
                &SourceId,
                &Operation,
            )
            .await?
        } else if Same {
            Previous
        } else if let MemoryTransferRecord::Active(Record) = Record {
            Some(
                MemoryArchive::WriteTransaction(
                    Transaction,
                    Archive,
                    &Grant.WorkspaceId,
                    &MemorySourceWrite {
                        OperationId: Operation,
                        SourceId: SourceId.clone(),
                        ExpectedRevision: Previous
                            .as_ref()
                            .map_or(0, |Value| Value.Source.Revision),
                        Actor: MemorySourceActor::External,
                        Provenance: MemorySourceProvenance {
                            Agent: None,
                            Web: Record.Document.Version.Provenance.Web.clone(),
                            Kind: MemorySourceKind::Document,
                            RecordId: format!("transfer:{}", Grant.Id),
                            Origin: Some(Origin.Space.clone()),
                            SessionId: None,
                            RunId: None,
                            CallId: None,
                            BlockIndex: None,
                            Execution: None,
                        },
                        MediaType: Record.Document.Version.MediaType.clone(),
                        Content: Record.Document.Content.clone(),
                    },
                )
                .await?,
            )
        } else {
            None
        };
    }
    Ok(MemoryTransferReceiptItem {
        Origin: Origin.clone(),
        Source: Target.as_ref().map(|Value| Value.Source.clone()),
        State: if Withdrawn
            || Target
                .as_ref()
                .is_some_and(|Value| Value.State == MemorySourceState::Deleted)
        {
            "Deleted"
        } else {
            "Active"
        }
        .into(),
    })
}

/// Metadata only: the Host owns transient original bytes, while this transaction
/// owns admission and immutable Run bindings.
pub(super) async fn AttachContributions(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Key: &str,
    Run: &str,
    Request: &RunRequest,
    Snapshot: &mut SessionSnapshot,
) -> Result<()> {
    let Rows = sqlx::query("SELECT g.* FROM MemoryFederationGrants g JOIN Sessions s ON s.Id=g.SessionId AND s.WorkspaceId=g.WorkspaceId WHERE g.SessionId=? AND g.SubmissionKey=? AND g.Kind='Receive' AND g.Mode='Transient' AND g.State!='Revoked' ORDER BY g.Id LIMIT 9")
        .bind(Session).bind(Key).fetch_all(&mut **Transaction).await.map_err(Database)?;
    Snapshot.SourceMemoryContributions = None;
    if Rows.is_empty() {
        return Ok(());
    }
    if Rows.len() > 8 {
        return Err(Fault::New(
            "Memory.Quota",
            "A Run can accept at most eight contribution grants",
        ));
    }
    if Request.Workflow.is_some() || Request.Compaction.is_some() {
        return Err(Fault::New(
            "Memory.ContributionScope",
            "Transient contributions require a main conversational Run",
        ));
    }
    ArmillaryServerPorts::SourceContext::Policy(Snapshot)?;
    let Policy = Snapshot
        .Recipe
        .SourceMemory
        .as_ref()
        .and_then(|Policy| Policy.Contributions.as_ref())
        .ok_or_else(|| {
            Fault::New(
                "Memory.ContributionScope",
                "Recipe does not authorize transient contributions",
            )
        })?;
    let mut References = vec![];
    let mut Bytes = 0_u64;
    let mut Count = 0_u64;
    for Row in Rows {
        let mut Grant = View(&Row)?;
        if Grant.RunId.is_some() {
            return Err(Conflict("Contribution already belongs to a Run"));
        }
        if Grant.Definition.Disconnect != Policy.OnUnavailable {
            return Err(Fault::New(
                "Memory.ContributionScope",
                "Grant disconnect policy differs from the recipe",
            ));
        }
        let Archive: MemoryArchiveDefinition = Decode(Row.get("Archive"))?;
        MemoryArchive::AuthorizeCurrent(Transaction, &Archive, &Grant.WorkspaceId).await?;
        let Receipt = Grant.LatestReceipt.as_ref();
        let Ready = Grant.State == "Ready"
            && Receipt.is_some_and(|Receipt| {
                Receipt.State == "Ready" && Receipt.ExpiresAtUnixMs > NowMs()
            });
        if !Ready && Policy.OnUnavailable == "Error" {
            return Err(Fault::New(
                "Memory.ContributionUnavailable",
                "Contribution is not ready at Run acceptance",
            ));
        }
        if let Some(Receipt) = Receipt {
            let Sources: Vec<_> = Receipt
                .Items
                .iter()
                .filter(|Item| Item.State == "Active")
                .map(|Item| Item.Origin.clone())
                .collect();
            if !Sources.is_empty() {
                // Reserve each bilateral grant's maximum: another packet cannot
                // enlarge the accepted context through a concurrent refresh.
                Bytes += Grant.Definition.MaxBytes;
                Count += Sources.len() as u64;
                References.push(MemoryContributionRef {
                    GrantId: Grant.Id.clone(),
                    ExportId: Receipt.ExportId.clone(),
                    EvidenceDigest: Receipt.EvidenceDigest.clone(),
                    AcceptedSequence: Receipt.Sequence,
                    Sources,
                    Disconnect: Grant.Definition.Disconnect.clone(),
                });
            }
        }
        Grant.RunId = Some(Run.into());
        SaveGrant(Transaction, &mut Grant).await?;
    }
    if Bytes > Policy.MaxBytes || Count > Policy.MaxSources {
        return Err(Fault::New(
            "Memory.Quota",
            "Accepted contribution grants exceed recipe byte/source reservations",
        ));
    }
    if !References.is_empty() {
        Snapshot.SourceMemoryContributions = Some(References);
    }
    Ok(())
}
/// A transient contribution lives only while its Run executes in this Host
/// process. This ends the live contributions of `run`, or of every Run when
/// the process that owned them is gone.
async fn EndContributions(
    Transaction: &mut Transaction<'_, Sqlite>,
    Run: Option<&str>,
) -> Result<()> {
    let Rows = sqlx::query("SELECT * FROM MemoryFederationGrants WHERE (?1 IS NULL OR RunId=?1) AND Mode='Transient' AND Kind='Receive' AND State IN ('Active','Ready')")
        .bind(Run).fetch_all(&mut **Transaction).await.map_err(Database)?;
    for Row in Rows {
        let mut Grant = View(&Row)?;
        Grant.State = "Unavailable".into();
        if let Some(Receipt) = &mut Grant.LatestReceipt {
            Receipt.State = "Unavailable".into();
        }
        SaveGrant(Transaction, &mut Grant).await?;
    }
    Ok(())
}
impl Store {
    pub async fn PendingMemoryContributions(
        &self,
        Session: &str,
        Key: &str,
    ) -> Result<Vec<MemoryFederationGrantView>> {
        let Rows = sqlx::query("SELECT g.* FROM MemoryFederationGrants g JOIN Sessions s ON s.Id=g.SessionId AND s.WorkspaceId=g.WorkspaceId WHERE g.SessionId=? AND g.SubmissionKey=? AND g.Kind='Receive' AND g.Mode='Transient' AND g.State!='Revoked' ORDER BY g.Id LIMIT 9")
            .bind(Session).bind(Key).fetch_all(&self.Pool).await.map_err(Database)?;
        Rows.iter().map(View).collect()
    }
    /// Validate every projection against current grant/ACL/lease state. Frozen
    /// references never grant permission by themselves.
    pub async fn ValidateMemoryContribution(
        &self,
        Session: &str,
        Run: &str,
        Workspace: &str,
        Reference: &MemoryContributionRef,
    ) -> Result<MemoryFederationGrantView> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Row = sqlx::query("SELECT g.* FROM MemoryFederationGrants g JOIN Sessions s ON s.Id=g.SessionId WHERE g.Id=? AND g.SessionId=? AND g.RunId=? AND g.WorkspaceId=? AND s.State!='Closed' AND g.Mode='Transient' AND g.Kind='Receive'")
            .bind(&Reference.GrantId).bind(Session).bind(Run).bind(Workspace).fetch_optional(&mut *Transaction).await.map_err(Database)?
            .ok_or_else(||Fault::New("Memory.ContributionScope","Contribution is not owned by this Run"))?;
        let Grant = View(&Row)?;
        let Archive: MemoryArchiveDefinition = Decode(Row.get("Archive"))?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, &Archive, Workspace).await?;
        let Valid = Grant.LatestReceipt.as_ref().is_some_and(|Receipt| {
            Receipt.State == "Ready"
                && Receipt.ExpiresAtUnixMs > NowMs()
                && Receipt.ExportId == Reference.ExportId
                && Receipt.EvidenceDigest == Reference.EvidenceDigest
                && Receipt.Sequence >= Reference.AcceptedSequence
                && Receipt.Items.len() == Reference.Sources.len()
                && Receipt
                    .Items
                    .iter()
                    .zip(&Reference.Sources)
                    .all(|(Item, Source)| Item.State == "Active" && &Item.Origin == Source)
        });
        if Grant.State != "Ready" || !Valid || Grant.Definition.Disconnect != Reference.Disconnect {
            return Err(Fault::New(
                "Memory.ContributionUnavailable",
                "Contribution expired, changed or was withdrawn",
            ));
        }
        Ok(Grant)
    }
    pub(crate) async fn RecoverMemoryContributions(&self) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        EndContributions(&mut Transaction, None).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn FinishMemoryContributions(&self, Run: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        EndContributions(&mut Transaction, Some(Run)).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
