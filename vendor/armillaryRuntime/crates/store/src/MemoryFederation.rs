//! Bilateral grant metadata and source-side signed manifests. Source text is never
//! copied into the federation journal; manifests hydrate authorized archive refs.
use super::*;
use ArmillaryCore::MemoryFederation as federation;

const MAX_GRANTS: i64 = 128;
const MAX_PACKETS: i64 = 4096;
const MAX_METADATA_BYTES: i64 = 64 * 1024 * 1024;

fn conflict(message: &str) -> Fault {
    Fault::new("memory.grantConflict", message)
}
async fn signingKey(transaction: &mut Transaction<'_, Sqlite>, authority: &str) -> Result<Vec<u8>> {
    if let Some(row) =
        sqlx::query("SELECT Authority,Key FROM MemorySigningIdentity WHERE Singleton=1")
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
    {
        if row.get::<&str, _>("Authority") != authority {
            return Err(Fault::new(
                "memory.signingKey",
                "Signing identity belongs to another Host",
            ));
        }
        return Ok(row.get("Key"));
    }
    let key = federation::generateKey()?;
    sqlx::query("INSERT INTO MemorySigningIdentity(Singleton,Authority,Key) VALUES(1,?,?)")
        .bind(authority)
        .bind(&key)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(key)
}
fn view(row: &SqliteRow) -> Result<MemoryFederationGrantView> {
    let mut view: MemoryFederationGrantView = decode(row.get("Body"))?;
    view.state = row.get("State");
    view.revision = row.get::<i64, _>("Revision") as u64;
    view.latestSequence = row.get::<i64, _>("LatestSequence") as u64;
    view.runId = row.get("RunId");
    Ok(view)
}
async fn grantRow(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
    workspace: &str,
    id: &str,
) -> Result<SqliteRow> {
    sqlx::query("SELECT * FROM MemoryFederationGrants WHERE Id=? AND Authority=? AND SpaceId=? AND WorkspaceId=?")
        .bind(id).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(workspace).fetch_optional(&mut **transaction).await.map_err(database)?
        .ok_or_else(||Fault::new("memory.grantNotFound","Grant is outside this archive and workspace"))
}
async fn checkPacketQuota(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
    bytes: usize,
) -> Result<()> {
    let row=sqlx::query("SELECT count(*) AS Count,coalesce(sum(length(CAST(p.Body AS BLOB))),0) AS Bytes FROM MemoryFederationPackets p JOIN MemoryFederationGrants g ON g.Id=p.GrantId WHERE g.Authority=? AND g.SpaceId=?")
        .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_one(&mut **transaction).await.map_err(database)?;
    if row.get::<i64, _>("Count") >= MAX_PACKETS
        || row.get::<i64, _>("Bytes").saturating_add(bytes as i64) > MAX_METADATA_BYTES
    {
        return Err(Fault::new(
            "memory.quota",
            "Federation receipt/metadata quota exceeded",
        ));
    }
    Ok(())
}
#[derive(serde::Serialize, serde::Deserialize)]
struct ExportManifest {
    header: MemoryTransferPayload,
    versions: Vec<MemorySourceVersion>,
}
async fn hydrate(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
    workspace: &str,
    plan: ExportManifest,
) -> Result<MemoryTransferPayload> {
    let mut payload = plan.header;
    for version in plan.versions {
        let head =
            MemoryArchive::head(transaction, &archive.identity, &version.source.sourceId).await?;
        if head.as_ref() != Some(&version) {
            return Err(Fault::new(
                "memory.exportChanged",
                "Exported original changed; submit a new refresh operation",
            ));
        }
        payload
            .records
            .push(if version.state == MemorySourceState::Deleted {
                MemoryTransferRecord::Deleted(MemoryDeletedTransferRecord {
                    kind: "deleted".into(),
                    source: version.source,
                })
            } else {
                let document = MemoryArchive::readTransaction(
                    transaction,
                    archive,
                    workspace,
                    &version.source,
                )
                .await?
                .ok_or_else(|| {
                    Fault::new(
                        "memory.exportChanged",
                        "Exported original is no longer readable",
                    )
                })?;
                MemoryTransferRecord::Active(MemoryActiveTransferRecord {
                    kind: "active".into(),
                    document,
                })
            });
    }
    Ok(payload)
}

impl Store {
    pub async fn memoryFederationIdentity(
        &self,
        authority: &str,
    ) -> Result<MemoryFederationIdentity> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let result =
            federation::identity(authority, &signingKey(&mut transaction, authority).await?)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn createMemoryGrant(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        request: &MemoryFederationGrantRequest,
        now: u64,
    ) -> Result<MemoryFederationGrantView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let local = federation::identity(
            &archive.identity.authority,
            &signingKey(&mut transaction, &archive.identity.authority).await?,
        )?;
        federation::validateGrant(archive, &local, request, now)?;
        let hash = ArmillaryCore::StableJson::digest(&json!([archive, workspace, request]));
        let old=sqlx::query("SELECT * FROM MemoryFederationGrants WHERE Authority=? AND SpaceId=? AND WorkspaceId=? AND OperationId=?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(workspace).bind(&request.operationId).fetch_optional(&mut **transaction).await.map_err(database)?;
        if let Some(old) = old {
            if old.get::<String, _>("RequestHash") != hash {
                return Err(conflict("Grant operation was used with another definition"));
            }
            return view(&old);
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM MemoryFederationGrants WHERE Authority=? AND SpaceId=?",
        )
        .bind(&archive.identity.authority)
        .bind(&archive.identity.spaceId)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if count >= MAX_GRANTS {
            return Err(Fault::new(
                "memory.quota",
                "Archive federation grant limit reached",
            ));
        }
        let session = if request.kind == "receive" && request.mode == "transient" {
            request.sessionId.as_deref()
        } else {
            None
        };
        if let Some(session) = session {
            let live:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions s WHERE Id=? AND WorkspaceId=? AND State='active' AND NOT EXISTS(SELECT 1 FROM Runs r WHERE r.SessionId=s.Id AND r.IdemKey=?))")
                .bind(session).bind(workspace).bind(&request.submissionKey).fetch_one(&mut **transaction).await.map_err(database)?;
            if !live {
                return Err(Fault::new(
                    "memory.contributionScope",
                    "Transient grant needs an active owned Session and unused submission key",
                ));
            }
        }
        if request.kind == "export" {
            for source in &request.sourceIds {
                if MemoryArchive::head(&mut transaction, &archive.identity, source)
                    .await?
                    .is_none()
                {
                    return Err(Fault::new(
                        "memory.sourceMissing",
                        "Export grant names an unknown original source",
                    ));
                }
            }
        }
        let result = MemoryFederationGrantView {
            id: id(),
            revision: 1,
            archive: VersionRef {
                id: archive.id.clone(),
                revision: archive.revision,
            },
            workspaceId: workspace.into(),
            definition: request.clone(),
            state: "active".into(),
            latestSequence: 0,
            latestReceipt: None,
            runId: None,
        };
        sqlx::query("INSERT INTO MemoryFederationGrants(Id,Authority,SpaceId,WorkspaceId,Archive,OperationId,RequestHash,Body,Kind,Mode,State,SessionId,SubmissionKey) VALUES(?,?,?,?,?,?,?,?,?,?,'active',?,?)")
            .bind(&result.id).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(workspace).bind(encode(archive)?).bind(&request.operationId).bind(hash).bind(encode(&result)?).bind(&request.kind).bind(&request.mode).bind(session).bind(session.and(request.submissionKey.as_deref())).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn memoryGrant(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        id: &str,
    ) -> Result<MemoryFederationGrantView> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        view(&grantRow(&mut transaction, archive, workspace, id).await?)
    }
    pub async fn memoryGrants(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
    ) -> Result<MemoryFederationGrantList> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let rows=sqlx::query("SELECT * FROM MemoryFederationGrants WHERE Authority=? AND SpaceId=? AND WorkspaceId=? ORDER BY rowid DESC LIMIT ?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(workspace).bind(crate::Limits::HISTORY_PAGE as i64 + 1).fetch_all(&mut *transaction).await.map_err(database)?;
        Ok(MemoryFederationGrantList {
            space: archive.identity.clone(),
            items: rows
                .iter()
                .take(crate::Limits::HISTORY_PAGE)
                .map(view)
                .collect::<Result<_>>()?,
            truncated: rows.len() > crate::Limits::HISTORY_PAGE,
        })
    }
    pub async fn exportMemoryPacket(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        grantId: &str,
        operation: &str,
        now: u64,
    ) -> Result<MemorySignedTransfer> {
        ValidateDocument("MemoryExportOperation",&json!({"archive":{"id":archive.id,"revision":archive.revision},"workspaceId":workspace,"grantId":grantId,"operationId":operation})).map_err(|_|conflict("Invalid export operation"))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = grantRow(&mut transaction, archive, workspace, grantId).await?;
        let mut grant = view(&row)?;
        if grant.definition.kind != "export" {
            return Err(conflict("A receiving grant cannot export originals"));
        }
        let authorization =
            MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await;
        // Only an explicit revocation or the loss of workspace access withdraws
        // a grant. Expiry depends on the clock, so it refuses this export and
        // leaves the grant and its packet sequence untouched.
        let revoked = grant.state == "revoked"
            || matches!(&authorization,Err(error) if error.code=="memory.workspace");
        if !revoked {
            authorization?;
            if grant.definition.expiresAtUnixMs <= now {
                return Err(Fault::new(
                    "memory.grantExpired",
                    "Export grant expired; no further packets are issued",
                ));
            }
        }
        let existing = if revoked {
            sqlx::query("SELECT Body,PacketDigest FROM MemoryFederationPackets WHERE GrantId=? AND json_extract(Body,'$.header.state')='revoked' ORDER BY Sequence DESC LIMIT 1").bind(grantId).fetch_optional(&mut **transaction).await.map_err(database)?
        } else {
            None
        };
        let existing = match existing { Some(row)=>Some(row), None=>sqlx::query("SELECT Body,PacketDigest FROM MemoryFederationPackets WHERE GrantId=? AND OperationId=?").bind(grantId).bind(operation).fetch_optional(&mut **transaction).await.map_err(database)? };
        if let Some(row) = existing {
            let plan: ExportManifest = decode(row.get("Body"))?;
            if revoked && plan.header.state != "revoked" {
                return Err(Fault::new(
                    "memory.exportChanged",
                    "Export grant was revoked; submit a new withdrawal operation",
                ));
            }
            if plan.header.state == "active" && plan.header.expiresAtUnixMs <= now {
                return Err(Fault::new(
                    "memory.grantExpired",
                    "Export packet expired; submit a new refresh operation",
                ));
            }
            let payload = hydrate(&mut transaction, archive, workspace, plan).await?;
            let packet = federation::sign(
                &archive.identity.authority,
                &signingKey(&mut transaction, &archive.identity.authority).await?,
                payload,
            )?;
            if ArmillaryCore::StableJson::digest(&json!(packet))
                != row.get::<String, _>("PacketDigest")
            {
                return Err(conflict(
                    "Export manifest does not reproduce its signed packet",
                ));
            }
            return Ok(packet);
        }
        grant.latestSequence = grant
            .latestSequence
            .checked_add(1)
            .filter(|next| *next <= ArmillaryCore::Limits::EXACT_INTEGER)
            .ok_or_else(|| conflict("Export sequence exhausted"))?;
        let expires = now.saturating_add(grant.definition.leaseSeconds * 1000);
        let mut plan = ExportManifest {
            header: MemoryTransferPayload {
                version: "1".into(),
                exportId: grant.id.clone(),
                grantId: grant
                    .definition
                    .destinationGrantId
                    .clone()
                    .expect("validated export"),
                sourceSpace: grant.definition.sourceSpace.clone(),
                destinationSpace: grant.definition.destinationSpace.clone(),
                mode: grant.definition.mode.clone(),
                sessionId: grant.definition.sessionId.clone(),
                submissionKey: grant.definition.submissionKey.clone(),
                disconnect: grant.definition.disconnect.clone(),
                sequence: grant.latestSequence,
                issuedAtUnixMs: now,
                expiresAtUnixMs: if revoked {
                    expires
                } else {
                    expires.min(grant.definition.expiresAtUnixMs)
                },
                state: if revoked { "revoked" } else { "active" }.into(),
                records: vec![],
            },
            versions: vec![],
        };
        if !revoked {
            for source in &grant.definition.sourceIds {
                plan.versions.push(
                    MemoryArchive::head(&mut transaction, &archive.identity, source)
                        .await?
                        .ok_or_else(|| conflict("Granted source metadata disappeared"))?,
                );
            }
        }
        if plan
            .versions
            .iter()
            .try_fold(0u64, |total, record| total.checked_add(record.bytes))
            .is_none_or(|bytes| bytes > grant.definition.maxBytes)
        {
            return Err(Fault::new(
                "memory.quota",
                "Granted sources exceed export byte limit",
            ));
        }
        let manifest = encode(&plan)?;
        if !revoked {
            checkPacketQuota(&mut transaction, archive, manifest.len()).await?;
        }
        let payload = hydrate(&mut transaction, archive, workspace, plan).await?;
        let bytes: usize = payload
            .records
            .iter()
            .map(|record| match record {
                MemoryTransferRecord::Active(record) => record.document.content.len(),
                _ => 0,
            })
            .sum();
        if bytes as u64 > grant.definition.maxBytes {
            return Err(Fault::new(
                "memory.quota",
                "Granted sources exceed export byte limit",
            ));
        }
        let packet = federation::sign(
            &archive.identity.authority,
            &signingKey(&mut transaction, &archive.identity.authority).await?,
            payload,
        )?;
        sqlx::query("INSERT INTO MemoryFederationPackets(GrantId,Sequence,OperationId,PacketDigest,Body) VALUES(?,?,?,?,?)")
            .bind(grantId).bind(grant.latestSequence as i64).bind(operation).bind(ArmillaryCore::StableJson::digest(&json!(packet))).bind(manifest).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE MemoryFederationGrants SET LatestSequence=?,State=?,Revision=Revision+1 WHERE Id=?")
            .bind(grant.latestSequence as i64).bind(if revoked{"revoked"}else{"active"}).bind(grantId).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(packet)
    }
}

pub(super) fn nowMs() -> u64 {
    let now: chrono::DateTime<chrono::Utc> = std::time::SystemTime::now().into();
    now.timestamp_millis().max(0) as u64
}

/// Imported archive bytes remain subject to their explicit disconnect policy.
/// Administrative inventory metadata may still show the source and its receipt.
pub(super) async fn sourceUsable(
    transaction: &mut Transaction<'_, Sqlite>,
    source: &MemorySourceRef,
) -> Result<bool> {
    let row=sqlx::query("SELECT g.*,m.Withdrawn FROM MemoryFederationSources m JOIN MemoryFederationGrants g ON g.Id=m.GrantId WHERE m.Authority=? AND m.SpaceId=? AND m.SourceId=?")
        .bind(&source.space.authority).bind(&source.space.spaceId).bind(&source.sourceId).fetch_optional(&mut **transaction).await.map_err(database)?;
    let Some(row) = row else {
        return Ok(true);
    };
    let grant = view(&row)?;
    if row.get::<i64, _>("Withdrawn") != 0
        || grant.state == "revoked"
        || grant.state == "unavailable"
    {
        return Ok(false);
    }
    let archive: MemoryArchiveDefinition = decode(row.get("Archive"))?;
    MemoryArchive::authorizeCurrent(transaction, &archive, &grant.workspaceId).await?;
    let valid = grant.latestReceipt.as_ref().is_some_and(|receipt| {
        receipt.state == "ready"
            && (grant.definition.disconnect == "retain" || receipt.expiresAtUnixMs > nowMs())
    });
    if !valid && grant.definition.disconnect == "error" {
        return Err(Fault::new(
            "memory.disconnected",
            "Transferred source requires a current signed lease",
        ));
    }
    Ok(valid)
}

async fn saveGrant(
    transaction: &mut Transaction<'_, Sqlite>,
    grant: &mut MemoryFederationGrantView,
) -> Result<()> {
    grant.revision = grant
        .revision
        .checked_add(1)
        .filter(|next| *next <= ArmillaryCore::Limits::EXACT_INTEGER)
        .ok_or_else(|| conflict("Grant revision exhausted"))?;
    sqlx::query("UPDATE MemoryFederationGrants SET State=?,Revision=?,LatestSequence=?,Body=?,RunId=? WHERE Id=?")
        .bind(&grant.state).bind(grant.revision as i64).bind(grant.latestSequence as i64).bind(encode(grant)?).bind(&grant.runId).bind(&grant.id).execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}
async fn withdrawAll(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
    grant: &MemoryFederationGrantView,
    operation: &str,
) -> Result<Vec<MemoryTransferReceiptItem>> {
    let rows = sqlx::query(
        "SELECT Origin,SourceId FROM MemoryFederationSources WHERE GrantId=? ORDER BY OriginId",
    )
    .bind(&grant.id)
    .fetch_all(&mut **transaction)
    .await
    .map_err(database)?;
    let mut items = vec![];
    for row in rows {
        let origin: MemorySourceRef = decode(row.get("Origin"))?;
        let sourceId: &str = row.get("SourceId");
        let result = MemoryArchive::retractImportTransaction(
            transaction,
            archive,
            &grant.workspaceId,
            sourceId,
            &format!(
                "transfer:{}",
                ArmillaryCore::StableJson::digest(&json!([grant.id, operation, sourceId]))
            ),
        )
        .await?;
        items.push(MemoryTransferReceiptItem {
            origin,
            source: result.map(|value| value.source),
            state: "deleted".into(),
        });
    }
    sqlx::query("UPDATE MemoryFederationSources SET Withdrawn=1 WHERE GrantId=?")
        .bind(&grant.id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(items)
}
impl Store {
    /// This deliberately permits revocation after current workspace access was
    /// removed. The exact original grant/workspace is still required, and the
    /// operation can only remove access and source bytes, never disclose them.
    pub async fn revokeMemoryGrant(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        grantId: &str,
        revision: u64,
    ) -> Result<MemoryFederationGrantView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = grantRow(&mut transaction, archive, workspace, grantId).await?;
        let mut grant = view(&row)?;
        if grant.state == "revoked" && grant.revision == revision.saturating_add(1) {
            return Ok(grant);
        }
        if grant.revision != revision {
            return Err(conflict("Grant changed before revocation"));
        }
        let pinned: MemoryArchiveDefinition = decode(row.get("Archive"))?;
        if grant.definition.kind == "receive" {
            let items = withdrawAll(&mut transaction, &pinned, &grant, "revoke").await?;
            if let Some(receipt) = &mut grant.latestReceipt {
                receipt.items = items;
            }
        }
        grant.state = "revoked".into();
        if let Some(receipt) = &mut grant.latestReceipt {
            receipt.state = "revoked".into();
        }
        saveGrant(&mut transaction, &mut grant).await?;
        transaction.commit().await.map_err(database)?;
        Ok(grant)
    }
    pub async fn receiveMemoryPacket(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        packet: &MemorySignedTransfer,
        now: u64,
    ) -> Result<MemoryTransferReceipt> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = grantRow(
            &mut transaction,
            archive,
            workspace,
            &packet.payload.grantId,
        )
        .await?;
        let mut grant = view(&row)?;
        federation::validatePacket(packet, &grant, now)?;
        let payload = &packet.payload;
        // Active packets require live target ACL; withdrawals can remove old
        // copies after that ACL was revoked, using only the pinned grant scope.
        if payload.state != "revoked" {
            MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
            if payload.mode == "transient" {
                let state: Option<String> =
                    sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=? AND WorkspaceId=?")
                        .bind(&payload.sessionId)
                        .bind(workspace)
                        .fetch_optional(&mut **transaction)
                        .await
                        .map_err(database)?;
                if !matches!(state.as_deref(), Some("active" | "paused" | "pausing")) {
                    return Err(Fault::new(
                        "memory.contributionScope",
                        "Contribution Session is closing or unavailable",
                    ));
                }
            }
        }
        let hash = ArmillaryCore::StableJson::digest(&json!(packet));
        if payload.sequence <= grant.latestSequence {
            if payload.sequence == grant.latestSequence
                && let Some(saved) = &grant.latestReceipt
            {
                if saved.packetDigest != hash {
                    return Err(conflict("Packet sequence has different signed bytes"));
                }
                let mut receipt = saved.clone();
                if matches!(grant.state.as_str(), "revoked" | "unavailable") {
                    receipt.state = grant.state.clone();
                }
                return Ok(receipt);
            }
            return Err(Fault::new(
                "memory.packetStale",
                "A newer packet is already accepted",
            ));
        }
        if matches!(grant.state.as_str(), "revoked" | "unavailable") && payload.state != "revoked" {
            return Err(Fault::new(
                "memory.grantRevoked",
                "Receiving grant no longer accepts source content",
            ));
        }
        if grant
            .latestReceipt
            .as_ref()
            .is_some_and(|receipt| receipt.exportId != payload.exportId)
        {
            return Err(conflict(
                "Receiving grant already belongs to another export",
            ));
        }
        let evidenceDigest = federation::evidenceDigest(&payload.records);
        let changedTransient = grant.definition.mode == "transient"
            && ((payload
                .records
                .iter()
                .any(|record| matches!(record, MemoryTransferRecord::Deleted(_))))
                || (grant.runId.is_some()
                    && grant
                        .latestReceipt
                        .as_ref()
                        .is_some_and(|receipt| receipt.evidenceDigest != evidenceDigest)));
        let pinned: MemoryArchiveDefinition = decode(row.get("Archive"))?;
        let mut receipt = MemoryTransferReceipt {
            grantId: grant.id.clone(),
            exportId: payload.exportId.clone(),
            sequence: payload.sequence,
            evidenceDigest,
            packetDigest: hash.clone(),
            state: if payload.state == "revoked" {
                "revoked"
            } else if changedTransient {
                "unavailable"
            } else {
                "ready"
            }
            .into(),
            mode: payload.mode.clone(),
            expiresAtUnixMs: payload.expiresAtUnixMs,
            items: vec![],
        };
        if payload.state == "revoked" || changedTransient {
            receipt.items = withdrawAll(
                &mut transaction,
                &pinned,
                &grant,
                &payload.sequence.to_string(),
            )
            .await?;
        } else {
            for record in &payload.records {
                receipt.items.push(
                    receiveRecord(&mut transaction, &pinned, &grant, payload.sequence, record)
                        .await?,
                );
            }
        }
        let body = encode(&receipt)?;
        // Terminal withdrawal updates the bounded grant row even when normal
        // receipt storage is full; no sequence of empty withdrawals grows disk.
        if receipt.state == "ready" {
            checkPacketQuota(&mut transaction, archive, body.len()).await?;
            sqlx::query("INSERT INTO MemoryFederationPackets(GrantId,Sequence,PacketDigest,Body) VALUES(?,?,?,?)")
                .bind(&grant.id).bind(payload.sequence as i64).bind(hash).bind(body).execute(&mut **transaction).await.map_err(database)?;
        }
        grant.latestSequence = payload.sequence;
        grant.state = receipt.state.clone();
        grant.latestReceipt = Some(receipt.clone());
        saveGrant(&mut transaction, &mut grant).await?;
        transaction.commit().await.map_err(database)?;
        Ok(receipt)
    }
}
async fn receiveRecord(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
    grant: &MemoryFederationGrantView,
    sequence: u64,
    record: &MemoryTransferRecord,
) -> Result<MemoryTransferReceiptItem> {
    let origin = federation::recordSource(record);
    let recordDigest = ArmillaryCore::StableJson::digest(&json!(record));
    let sourceId = federation::destinationSourceId(&grant.id, origin);
    let old = sqlx::query("SELECT * FROM MemoryFederationSources WHERE GrantId=? AND OriginId=?")
        .bind(&grant.id)
        .bind(&origin.sourceId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
    let mut withdrawn = false;
    let mut same = false;
    if let Some(old) = old {
        let previous: MemorySourceRef = decode(old.get("Origin"))?;
        if origin.revision < previous.revision || origin.epoch < previous.epoch {
            return Err(Fault::new(
                "memory.packetStale",
                "Origin revision or epoch moved backwards",
            ));
        }
        same = origin.revision == previous.revision;
        if same && (origin != &previous || old.get::<String, _>("RecordDigest") != recordDigest) {
            return Err(conflict("An immutable origin revision changed"));
        }
        withdrawn = old.get::<i64, _>("Withdrawn") != 0;
    }
    withdrawn |= matches!(record, MemoryTransferRecord::Deleted(_));
    // Register the exact origin mapping before the shared withdrawal path.
    sqlx::query("INSERT INTO MemoryFederationSources(GrantId,OriginId,Origin,RecordDigest,Authority,SpaceId,SourceId,Withdrawn) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(GrantId,OriginId) DO UPDATE SET Origin=excluded.Origin,RecordDigest=excluded.RecordDigest,Withdrawn=excluded.Withdrawn")
        .bind(&grant.id).bind(&origin.sourceId).bind(encode(origin)?).bind(recordDigest).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(&sourceId).bind(withdrawn).execute(&mut **transaction).await.map_err(database)?;
    let mut target = None;
    let operation = format!(
        "transfer:{}",
        ArmillaryCore::StableJson::digest(&json!([grant.id, sequence, origin]))
    );
    if grant.definition.mode == "durable" {
        let previous = MemoryArchive::head(transaction, &archive.identity, &sourceId).await?;
        target = if withdrawn {
            MemoryArchive::retractImportTransaction(
                transaction,
                archive,
                &grant.workspaceId,
                &sourceId,
                &operation,
            )
            .await?
        } else if same {
            previous
        } else if let MemoryTransferRecord::Active(record) = record {
            Some(
                MemoryArchive::writeTransaction(
                    transaction,
                    archive,
                    &grant.workspaceId,
                    &MemorySourceWrite {
                        operationId: operation,
                        sourceId: sourceId.clone(),
                        expectedRevision: previous
                            .as_ref()
                            .map_or(0, |value| value.source.revision),
                        actor: MemorySourceActor::External,
                        provenance: MemorySourceProvenance {
                            web: record.document.version.provenance.web.clone(),
                            kind: MemorySourceKind::Document,
                            recordId: format!("transfer:{}", grant.id),
                            origin: Some(origin.space.clone()),
                            sessionId: None,
                            runId: None,
                            callId: None,
                            blockIndex: None,
                            execution: None,
                        },
                        mediaType: record.document.version.mediaType.clone(),
                        content: record.document.content.clone(),
                    },
                )
                .await?,
            )
        } else {
            None
        };
    }
    Ok(MemoryTransferReceiptItem {
        origin: origin.clone(),
        source: target.as_ref().map(|value| value.source.clone()),
        state: if withdrawn
            || target
                .as_ref()
                .is_some_and(|value| value.state == MemorySourceState::Deleted)
        {
            "deleted"
        } else {
            "active"
        }
        .into(),
    })
}

/// Metadata only: the Host owns transient original bytes, while this transaction
/// owns admission and immutable Run bindings.
pub(super) async fn attachContributions(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    key: &str,
    run: &str,
    request: &RunRequest,
    snapshot: &mut SessionSnapshot,
) -> Result<()> {
    let rows = sqlx::query("SELECT g.* FROM MemoryFederationGrants g JOIN Sessions s ON s.Id=g.SessionId AND s.WorkspaceId=g.WorkspaceId WHERE g.SessionId=? AND g.SubmissionKey=? AND g.Kind='receive' AND g.Mode='transient' AND g.State!='revoked' ORDER BY g.Id LIMIT 9")
        .bind(session).bind(key).fetch_all(&mut **transaction).await.map_err(database)?;
    snapshot.sourceMemoryContributions = None;
    if rows.is_empty() {
        return Ok(());
    }
    if rows.len() > 8 {
        return Err(Fault::new(
            "memory.quota",
            "A Run can accept at most eight contribution grants",
        ));
    }
    if request.workflow.is_some() || request.compaction.is_some() {
        return Err(Fault::new(
            "memory.contributionScope",
            "Transient contributions require a main conversational Run",
        ));
    }
    ArmillaryCore::SourceContext::policy(snapshot)?;
    let policy = snapshot
        .recipe
        .sourceMemory
        .as_ref()
        .and_then(|policy| policy.contributions.as_ref())
        .ok_or_else(|| {
            Fault::new(
                "memory.contributionScope",
                "Recipe does not authorize transient contributions",
            )
        })?;
    let mut references = vec![];
    let mut bytes = 0_u64;
    let mut count = 0_u64;
    for row in rows {
        let mut grant = view(&row)?;
        if grant.runId.is_some() {
            return Err(conflict("Contribution already belongs to a Run"));
        }
        if grant.definition.disconnect != policy.onUnavailable {
            return Err(Fault::new(
                "memory.contributionScope",
                "Grant disconnect policy differs from the recipe",
            ));
        }
        let archive: MemoryArchiveDefinition = decode(row.get("Archive"))?;
        MemoryArchive::authorizeCurrent(transaction, &archive, &grant.workspaceId).await?;
        let receipt = grant.latestReceipt.as_ref();
        let ready = grant.state == "ready"
            && receipt.is_some_and(|receipt| {
                receipt.state == "ready" && receipt.expiresAtUnixMs > nowMs()
            });
        if !ready && policy.onUnavailable == "error" {
            return Err(Fault::new(
                "memory.contributionUnavailable",
                "Contribution is not ready at Run acceptance",
            ));
        }
        if let Some(receipt) = receipt {
            let sources: Vec<_> = receipt
                .items
                .iter()
                .filter(|item| item.state == "active")
                .map(|item| item.origin.clone())
                .collect();
            if !sources.is_empty() {
                // Reserve each bilateral grant's maximum: another packet cannot
                // enlarge the accepted context through a concurrent refresh.
                bytes += grant.definition.maxBytes;
                count += sources.len() as u64;
                references.push(MemoryContributionRef {
                    grantId: grant.id.clone(),
                    exportId: receipt.exportId.clone(),
                    evidenceDigest: receipt.evidenceDigest.clone(),
                    acceptedSequence: receipt.sequence,
                    sources,
                    disconnect: grant.definition.disconnect.clone(),
                });
            }
        }
        grant.runId = Some(run.into());
        saveGrant(transaction, &mut grant).await?;
    }
    if bytes > policy.maxBytes || count > policy.maxSources {
        return Err(Fault::new(
            "memory.quota",
            "Accepted contribution grants exceed recipe byte/source reservations",
        ));
    }
    if !references.is_empty() {
        snapshot.sourceMemoryContributions = Some(references);
    }
    Ok(())
}
/// A transient contribution lives only while its Run executes in this Host
/// process. This ends the live contributions of `run`, or of every Run when
/// the process that owned them is gone.
async fn endContributions(
    transaction: &mut Transaction<'_, Sqlite>,
    run: Option<&str>,
) -> Result<()> {
    let rows = sqlx::query("SELECT * FROM MemoryFederationGrants WHERE (?1 IS NULL OR RunId=?1) AND Mode='transient' AND Kind='receive' AND State IN ('active','ready')")
        .bind(run).fetch_all(&mut **transaction).await.map_err(database)?;
    for row in rows {
        let mut grant = view(&row)?;
        grant.state = "unavailable".into();
        if let Some(receipt) = &mut grant.latestReceipt {
            receipt.state = "unavailable".into();
        }
        saveGrant(transaction, &mut grant).await?;
    }
    Ok(())
}
impl Store {
    pub async fn pendingMemoryContributions(
        &self,
        session: &str,
        key: &str,
    ) -> Result<Vec<MemoryFederationGrantView>> {
        let rows = sqlx::query("SELECT g.* FROM MemoryFederationGrants g JOIN Sessions s ON s.Id=g.SessionId AND s.WorkspaceId=g.WorkspaceId WHERE g.SessionId=? AND g.SubmissionKey=? AND g.Kind='receive' AND g.Mode='transient' AND g.State!='revoked' ORDER BY g.Id LIMIT 9")
            .bind(session).bind(key).fetch_all(&self.pool).await.map_err(database)?;
        rows.iter().map(view).collect()
    }
    /// Validate every projection against current grant/ACL/lease state. Frozen
    /// references never grant permission by themselves.
    pub async fn validateMemoryContribution(
        &self,
        session: &str,
        run: &str,
        workspace: &str,
        reference: &MemoryContributionRef,
    ) -> Result<MemoryFederationGrantView> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let row = sqlx::query("SELECT g.* FROM MemoryFederationGrants g JOIN Sessions s ON s.Id=g.SessionId WHERE g.Id=? AND g.SessionId=? AND g.RunId=? AND g.WorkspaceId=? AND s.State!='closed' AND g.Mode='transient' AND g.Kind='receive'")
            .bind(&reference.grantId).bind(session).bind(run).bind(workspace).fetch_optional(&mut *transaction).await.map_err(database)?
            .ok_or_else(||Fault::new("memory.contributionScope","Contribution is not owned by this Run"))?;
        let grant = view(&row)?;
        let archive: MemoryArchiveDefinition = decode(row.get("Archive"))?;
        MemoryArchive::authorizeCurrent(&mut transaction, &archive, workspace).await?;
        let valid = grant.latestReceipt.as_ref().is_some_and(|receipt| {
            receipt.state == "ready"
                && receipt.expiresAtUnixMs > nowMs()
                && receipt.exportId == reference.exportId
                && receipt.evidenceDigest == reference.evidenceDigest
                && receipt.sequence >= reference.acceptedSequence
                && receipt.items.len() == reference.sources.len()
                && receipt
                    .items
                    .iter()
                    .zip(&reference.sources)
                    .all(|(item, source)| item.state == "active" && &item.origin == source)
        });
        if grant.state != "ready" || !valid || grant.definition.disconnect != reference.disconnect {
            return Err(Fault::new(
                "memory.contributionUnavailable",
                "Contribution expired, changed or was withdrawn",
            ));
        }
        Ok(grant)
    }
    pub(crate) async fn recoverMemoryContributions(&self) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        endContributions(&mut transaction, None).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn finishMemoryContributions(&self, run: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        endContributions(&mut transaction, Some(run)).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
