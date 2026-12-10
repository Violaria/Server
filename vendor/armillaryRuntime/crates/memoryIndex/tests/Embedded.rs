use ArmillaryCore::{
    digest,
    MemoryChunks::{Chunking, SourceChunker},
    MemoryIndexContracts::*,
};
use ArmillaryMemoryIndex::{EmbeddedIndex, StructureChunker};
use ArmillaryProtocol::*;

fn target(space: &str, dense: bool) -> IndexTarget {
    IndexTarget {
        space: MemorySpaceIdentity {
            authority: "host-a".into(),
            spaceId: space.into(),
        },
        generation: digest(b"generation-a"),
        lineage: None,
        spec: IndexSpec {
            chunking: Chunking::default(),
            embedding: dense.then(|| EmbeddingSpec {
                binding: VersionRef {
                    id: "embedding".into(),
                    revision: 1,
                },
                fingerprint: digest(b"embedding-model-v1"),
                dimensions: 3,
            }),
        },
    }
}
fn rows(target: &IndexTarget, id: &str, text: &str, vector: Option<Vec<f32>>) -> Vec<IndexRow> {
    let doc = MemorySourceDocument {
        content: text.into(),
        version: MemorySourceVersion {
            source: MemorySourceRef {
                space: target.space.clone(),
                sourceId: id.into(),
                revision: 1,
                epoch: 1,
                digest: digest(text.as_bytes()),
            },
            state: MemorySourceState::Active,
            actor: MemorySourceActor::User,
            provenance: MemorySourceProvenance {
                web: None,
                execution: None,
                kind: MemorySourceKind::Document,
                recordId: id.into(),
                sessionId: None,
                runId: None,
                callId: None,
                blockIndex: None,
                origin: None,
            },
            mediaType: "text/plain".into(),
            bytes: text.len() as u64,
        },
    };
    StructureChunker
        .chunk(&doc, &target.spec.chunking)
        .unwrap()
        .chunks
        .into_iter()
        .map(|chunk| IndexRow {
            chunk: chunk.reference,
            text: chunk.text,
            kind: MemorySourceKind::Document,
            actor: MemorySourceActor::User,
            vector: vector.clone(),
        })
        .collect()
}
fn manifest(rows: &[IndexRow]) -> Vec<(String, String)> {
    rows.iter()
        .map(|row| (row.chunk.id.clone(), row.digest()))
        .collect()
}

#[tokio::test]
async fn lexicalMultilingualExactIdsFiltersReopenAndImmutableSnapshots() {
    let dir = tempfile::tempdir().unwrap();
    let projectTarget = target("project", false);
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    index.create(&projectTarget).await.unwrap();
    index.create(&projectTarget).await.unwrap();
    let originals = [
        ("zh", "擒纵机构管理记忆，服务器端口 43127，保留原始记录。"),
        (
            "en",
            "The observatory stores immutable evidence under Alpha_7291.",
        ),
        ("la", "Memoria stellarum manet. Instrumentum astronomicum."),
        ("quote' OR true --", "Private unrelated calibration."),
    ];
    let all: Vec<_> = originals
        .iter()
        .flat_map(|(id, text)| rows(&projectTarget, id, text, None))
        .collect();
    index.upsert(&projectTarget, &all).await.unwrap();
    index.upsert(&projectTarget, &all).await.unwrap();
    let snapshot = index
        .snapshot(&projectTarget, &manifest(&all))
        .await
        .unwrap();
    assert_eq!(snapshot.rows, 4);
    for (query, expected) in [
        ("擒纵机构", "zh"),
        ("43127", "zh"),
        ("immutable", "en"),
        ("7291", "en"),
        ("stellarum", "la"),
    ] {
        let found = index
            .candidates(
                &snapshot,
                &CandidateQuery::Lexical(query.into()),
                &CandidateFilter::default(),
                5,
            )
            .await
            .unwrap();
        assert!(
            found
                .iter()
                .any(|row| row.chunk.source.sourceId == expected),
            "query: {query}, found: {found:?}"
        );
    }
    let filter = CandidateFilter {
        sourceIds: vec!["quote' OR true --".into()],
        ..Default::default()
    };
    assert!(
        index
            .candidates(
                &snapshot,
                &CandidateQuery::Lexical("immutable".into()),
                &filter,
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    let private = index
        .candidates(
            &snapshot,
            &CandidateQuery::Lexical("Private".into()),
            &filter,
            5,
        )
        .await
        .unwrap();
    assert_eq!(private.len(), 1);
    let other = target("other", false);
    index.create(&other).await.unwrap();
    assert!(index.upsert(&other, &all).await.is_err());
    let empty = index.snapshot(&other, &[]).await.unwrap();
    assert!(
        index
            .candidates(
                &empty,
                &CandidateQuery::Lexical("43127".into()),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    let newer = rows(&projectTarget, "new", "Supernova discovery", None);
    index.upsert(&projectTarget, &newer).await.unwrap();
    assert!(
        index
            .candidates(
                &snapshot,
                &CandidateQuery::Lexical("Supernova".into()),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    drop(index);
    let reopened = EmbeddedIndex::open(dir.path()).await.unwrap();
    let found = reopened
        .candidates(
            &snapshot,
            &CandidateQuery::Lexical("stellarum".into()),
            &CandidateFilter::default(),
            5,
        )
        .await
        .unwrap();
    assert_eq!(found[0].chunk.source.sourceId, "la");
    assert!(
        reopened
            .snapshot(&projectTarget, &manifest(&all))
            .await
            .is_err()
    );
    reopened.remove(&other).await.unwrap();
    reopened.remove(&other).await.unwrap();
}

#[tokio::test]
async fn densePersistenceFingerprintNumericBoundsAndManifestValidation() {
    let dir = tempfile::tempdir().unwrap();
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    let target = target("dense", true);
    index.create(&target).await.unwrap();
    let mut all = rows(&target, "a", "星月运行", Some(vec![1.0, 0.0, 0.0]));
    all.extend(rows(
        &target,
        "b",
        "thermal calibration",
        Some(vec![0.0, 1.0, 0.0]),
    ));
    for vector in [
        vec![0.0; 3],
        vec![1.0; 2],
        vec![f32::NAN, 0.0, 1.0],
        vec![f32::INFINITY, 0.0, 1.0],
    ] {
        let mut bad = all[0].clone();
        bad.vector = Some(vector);
        assert!(index.upsert(&target, &[bad]).await.is_err());
    }
    index.upsert(&target, &all).await.unwrap();
    let mut wrong = manifest(&all);
    wrong[0].1 = digest(b"different");
    assert!(index.snapshot(&target, &wrong).await.is_err());
    let snapshot = index.snapshot(&target, &manifest(&all)).await.unwrap();
    drop(index);
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    let query = CandidateQuery::Dense {
        vector: vec![0.9, 0.1, 0.0],
        fingerprint: target.spec.embedding.as_ref().unwrap().fingerprint.clone(),
    };
    let found = index
        .candidates(&snapshot, &query, &CandidateFilter::default(), 2)
        .await
        .unwrap();
    assert_eq!(found[0].chunk.source.sourceId, "a");
    let filter = CandidateFilter {
        sourceIds: vec!["b".into()],
        ..Default::default()
    };
    let found = index
        .candidates(&snapshot, &query, &filter, 2)
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].chunk.source.sourceId, "b");
    let stale = CandidateQuery::Dense {
        vector: vec![1.0, 0.0, 0.0],
        fingerprint: digest(b"model-v2"),
    };
    assert!(
        index
            .candidates(&snapshot, &stale, &CandidateFilter::default(), 2)
            .await
            .is_err()
    );
    assert!(
        index
            .candidates(&snapshot, &query, &CandidateFilter::default(), 1001)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn metadataCountsTowardBatchResourceLimits() {
    let dir = tempfile::tempdir().unwrap();
    let target = target("metadata", false);
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    let mut batch = Vec::new();
    for index in 0..65 {
        let mut row = rows(&target, &format!("source-{index}"), "tiny", None).remove(0);
        row.chunk.headingPath = vec!["x".repeat(4096); 16];
        batch.push(row);
    }
    // Reject before allocating Arrow arrays or opening a table. Text alone is 260 bytes.
    assert_eq!(
        index.upsert(&target, &batch).await.unwrap_err().code,
        "memory.indexInvalid"
    );
}

#[tokio::test]
async fn inspectionRejectsMissingOrCorruptDerivedManifests() {
    let dir = tempfile::tempdir().unwrap();
    let target = target("corruption", false);
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    index.create(&target).await.unwrap();
    let rows = rows(&target, "doc", "immutable original evidence", None);
    index.upsert(&target, &rows).await.unwrap();
    let snapshot = index.snapshot(&target, &manifest(&rows)).await.unwrap();
    index.verify(&snapshot).await.unwrap();
    let mut wrong = snapshot.clone();
    wrong.manifestDigest = digest(b"wrong");
    assert!(index.verify(&wrong).await.is_err());
    let table = target.tableName(&index.identity());
    drop(index);
    let versions = dir.path().join(format!("{table}.lance/_versions"));
    let mut count = 0;
    for entry in std::fs::read_dir(versions).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            std::fs::write(path, b"corrupt index manifest").unwrap();
            count += 1;
        }
    }
    assert!(count > 0);
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    assert!(index.verify(&snapshot).await.is_err());
    index.remove(&target).await.unwrap();
    assert!(index.verify(&snapshot).await.is_err());
    index.remove(&target).await.unwrap();
}

#[tokio::test]
async fn frozenVersionIsOneFragmentAndRemovalDiscardsItsCachedHandle() {
    let dir = tempfile::tempdir().unwrap();
    let target = target("compaction", false);
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    let lexical = |text: &str| CandidateQuery::Lexical(text.into());
    index.create(&target).await.unwrap();
    let mut first = Vec::new();
    for (id, text) in [
        ("a", "Aldebaran rises"),
        ("b", "Betelgeuse dims"),
        ("c", "Capella sets"),
    ] {
        let batch = rows(&target, id, text, None);
        index.upsert(&target, &batch).await.unwrap();
        first.extend(batch);
    }
    let before = index.snapshot(&target, &manifest(&first)).await.unwrap();
    let stored = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap()
        .open_table(target.tableName(&index.identity()))
        .version(before.version)
        .execute()
        .await
        .unwrap();
    assert_eq!(
        stored.stats().await.unwrap().fragment_stats.num_fragments,
        1
    );
    drop(stored);
    let found = index
        .candidates(
            &before,
            &lexical("Betelgeuse"),
            &CandidateFilter::default(),
            5,
        )
        .await
        .unwrap();
    assert_eq!(found[0].chunk.source.sourceId, "b");

    index.remove(&target).await.unwrap();
    assert!(
        index
            .candidates(
                &before,
                &lexical("Betelgeuse"),
                &CandidateFilter::default(),
                5
            )
            .await
            .is_err()
    );
    // The rebuilt table reuses the name and reaches the same version number.
    index.create(&target).await.unwrap();
    let mut second = Vec::new();
    for (id, text) in [
        ("d", "Deneb climbs"),
        ("e", "Electra fades"),
        ("f", "Fomalhaut sinks"),
    ] {
        let batch = rows(&target, id, text, None);
        index.upsert(&target, &batch).await.unwrap();
        second.extend(batch);
    }
    let after = index.snapshot(&target, &manifest(&second)).await.unwrap();
    assert_eq!(after.version, before.version);
    let found = index
        .candidates(&after, &lexical("Electra"), &CandidateFilter::default(), 5)
        .await
        .unwrap();
    assert_eq!(found[0].chunk.source.sourceId, "e");
    assert!(
        index
            .candidates(
                &after,
                &lexical("Betelgeuse"),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    index.verify(&after).await.unwrap();
}

#[tokio::test]
async fn aLineageWritesOnlyWhatChangedAndKeepsItsEarlierVersionsWhole() {
    let dir = tempfile::tempdir().unwrap();
    let first = target("lineage", true);
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    let vector = |x: f32| Some(vec![x, 1.0, 0.5]);
    index.create(&first).await.unwrap();
    let kept = rows(&first, "kept", "Aldebaran rises", vector(0.1));
    let replaced = rows(&first, "replaced", "Betelgeuse dims", vector(0.2));
    let all = [kept.clone(), replaced.clone()].concat();
    assert!(
        index
            .reconcile(&first, &manifest(&all))
            .await
            .unwrap()
            .is_empty()
    );
    index.upsert(&first, &all).await.unwrap();
    let before = index.snapshot(&first, &manifest(&all)).await.unwrap();

    let second = IndexTarget {
        generation: digest(b"generation-b"),
        lineage: Some(first.generation.clone()),
        ..first.clone()
    };
    assert_eq!(
        second.tableName(&index.identity()),
        first.tableName(&index.identity())
    );
    let added = rows(&second, "added", "Capella sets", vector(0.3));
    let next = [kept.clone(), added.clone()].concat();
    let stored = index.reconcile(&second, &manifest(&next)).await.unwrap();
    assert_eq!(
        stored,
        kept.iter()
            .map(|row| row.chunk.id.clone())
            .collect::<Vec<_>>()
    );
    index.upsert(&second, &added).await.unwrap();
    let after = index.snapshot(&second, &manifest(&next)).await.unwrap();
    assert!(after.version > before.version);
    for (snapshot, word, expected) in [
        (&after, "Capella", Some("added")),
        (&after, "Aldebaran", Some("kept")),
        (&after, "Betelgeuse", None),
        (&before, "Betelgeuse", Some("replaced")),
        (&before, "Capella", None),
    ] {
        let found = index
            .candidates(
                snapshot,
                &CandidateQuery::Lexical(word.into()),
                &CandidateFilter::default(),
                5,
            )
            .await
            .unwrap();
        assert_eq!(
            found.first().map(|hit| hit.chunk.source.sourceId.as_str()),
            expected,
            "{word}"
        );
    }
    index.verify(&before).await.unwrap();
    index.verify(&after).await.unwrap();
}

#[tokio::test]
async fn theEmbeddedEngineDeclaresTheIdentityStoredIndexesAreNamedBy() {
    let dir = tempfile::tempdir().unwrap();
    let index = EmbeddedIndex::open(dir.path()).await.unwrap();
    let identity = index.identity();
    // Table names digest this identity: a silent change would orphan every index.
    for (dense, fingerprint, table) in [
        (
            false,
            "b9ff64aaf39b0d90becb88a0266000b5d1f82ec289ce31ebfbf2176fc1e724d5",
            "g_7a7344cd74839e1ac7b43ab6646a09ef0e52c0877e80b3c7ce945be344ad00b8",
        ),
        (
            true,
            "73b8ba7198826126b06a6d43d3694793000346901737e101bdbbaec18c58f00a",
            "g_1e247fa8602358c1d96cac53472d1304b16e9a95a4c2a18b7c5bc436fe3c8e54",
        ),
    ] {
        let target = target("space-a", dense);
        assert_eq!(target.spec.fingerprint(&identity), fingerprint);
        assert_eq!(target.tableName(&identity), table);
        index.create(&target).await.unwrap();
        assert!(dir.path().join(format!("{table}.lance")).is_dir());
    }
}
