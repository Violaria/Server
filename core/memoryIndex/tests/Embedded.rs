use ArmillaryMemoryIndex::{EmbeddedIndex, StructureChunker};
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Digest,
    MemoryChunks::{Chunking, SourceChunker},
    MemoryIndexContracts::*,
};

fn Target(Space: &str, Dense: bool) -> IndexTarget {
    IndexTarget {
        Space: MemorySpaceIdentity {
            Authority: "host-a".into(),
            SpaceId: Space.into(),
        },
        Generation: Digest(b"generation-a"),
        Lineage: None,
        Spec: IndexSpec {
            Chunking: Chunking::default(),
            Embedding: Dense.then(|| EmbeddingSpec {
                Binding: VersionRef {
                    Id: "embedding".into(),
                    Revision: 1,
                },
                Fingerprint: Digest(b"embedding-model-v1"),
                Dimensions: 3,
            }),
        },
    }
}
fn Rows(Target: &IndexTarget, Id: &str, Text: &str, Vector: Option<Vec<f32>>) -> Vec<IndexRow> {
    let Doc = MemorySourceDocument {
        Content: Text.into(),
        Version: MemorySourceVersion {
            Source: MemorySourceRef {
                Space: Target.Space.clone(),
                SourceId: Id.into(),
                Revision: 1,
                Epoch: 1,
                Digest: Digest(Text.as_bytes()),
            },
            State: MemorySourceState::Active,
            Actor: MemorySourceActor::User,
            Provenance: MemorySourceProvenance {
                Agent: None,
                Web: None,
                Execution: None,
                Kind: MemorySourceKind::Document,
                RecordId: Id.into(),
                SessionId: None,
                RunId: None,
                CallId: None,
                BlockIndex: None,
                Origin: None,
            },
            MediaType: "text/plain".into(),
            Bytes: Text.len() as u64,
            LaterProvenances: None,
            Entry: None,
        },
    };
    StructureChunker
        .Chunk(&Doc, &Target.Spec.Chunking)
        .unwrap()
        .Chunks
        .into_iter()
        .map(|Chunk| IndexRow {
            Chunk: Chunk.Reference,
            Text: Chunk.Text,
            Kind: MemorySourceKind::Document,
            Actor: MemorySourceActor::User,
            Vector: Vector.clone(),
            Terms: None,
        })
        .collect()
}
fn Manifest(Rows: &[IndexRow]) -> Vec<(String, String)> {
    Rows.iter()
        .map(|Row| (Row.Chunk.Id.clone(), Row.Digest()))
        .collect()
}

#[tokio::test]
async fn LexicalMultilingualExactIdsFiltersReopenAndImmutableSnapshots() {
    let Dir = tempfile::tempdir().unwrap();
    let ProjectTarget = Target("Project", false);
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    Index.Create(&ProjectTarget).await.unwrap();
    Index.Create(&ProjectTarget).await.unwrap();
    let Originals = [
        ("zh", "擒纵机构管理记忆，服务器端口 43127，保留原始记录。"),
        (
            "en",
            "The observatory stores immutable evidence under Alpha_7291.",
        ),
        ("la", "Memoria stellarum manet. Instrumentum astronomicum."),
        ("quote' OR true --", "Private unrelated calibration."),
    ];
    let All: Vec<_> = Originals
        .iter()
        .flat_map(|(Id, Text)| Rows(&ProjectTarget, Id, Text, None))
        .collect();
    Index.Upsert(&ProjectTarget, &All).await.unwrap();
    Index.Upsert(&ProjectTarget, &All).await.unwrap();
    let Snapshot = Index
        .Snapshot(&ProjectTarget, &Manifest(&All))
        .await
        .unwrap();
    assert_eq!(Snapshot.Rows, 4);
    for (Query, Expected) in [
        ("擒纵机构", "zh"),
        ("43127", "zh"),
        ("immutable", "en"),
        ("7291", "en"),
        ("stellarum", "la"),
    ] {
        let Found = Index
            .Candidates(
                &Snapshot,
                &CandidateQuery::Lexical(Query.into()),
                &CandidateFilter::default(),
                5,
            )
            .await
            .unwrap();
        assert!(
            Found
                .iter()
                .any(|Row| Row.Chunk.Source.SourceId == Expected),
            "query: {Query}, found: {Found:?}"
        );
    }
    let Filter = CandidateFilter {
        SourceIds: vec!["quote' OR true --".into()],
        ..Default::default()
    };
    assert!(
        Index
            .Candidates(
                &Snapshot,
                &CandidateQuery::Lexical("immutable".into()),
                &Filter,
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    let Private = Index
        .Candidates(
            &Snapshot,
            &CandidateQuery::Lexical("Private".into()),
            &Filter,
            5,
        )
        .await
        .unwrap();
    assert_eq!(Private.len(), 1);
    let Other = Target("other", false);
    Index.Create(&Other).await.unwrap();
    assert!(Index.Upsert(&Other, &All).await.is_err());
    let Empty = Index.Snapshot(&Other, &[]).await.unwrap();
    assert!(
        Index
            .Candidates(
                &Empty,
                &CandidateQuery::Lexical("43127".into()),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    let Newer = Rows(&ProjectTarget, "new", "Supernova discovery", None);
    Index.Upsert(&ProjectTarget, &Newer).await.unwrap();
    assert!(
        Index
            .Candidates(
                &Snapshot,
                &CandidateQuery::Lexical("Supernova".into()),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    drop(Index);
    let Reopened = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    let Found = Reopened
        .Candidates(
            &Snapshot,
            &CandidateQuery::Lexical("stellarum".into()),
            &CandidateFilter::default(),
            5,
        )
        .await
        .unwrap();
    assert_eq!(Found[0].Chunk.Source.SourceId, "la");
    assert!(
        Reopened
            .Snapshot(&ProjectTarget, &Manifest(&All))
            .await
            .is_err()
    );
    Reopened.Remove(&Other).await.unwrap();
    Reopened.Remove(&Other).await.unwrap();
}

#[tokio::test]
async fn DensePersistenceFingerprintNumericBoundsAndManifestValidation() {
    let Dir = tempfile::tempdir().unwrap();
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    let Target = Target("Dense", true);
    Index.Create(&Target).await.unwrap();
    let mut All = Rows(&Target, "a", "星月运行", Some(vec![1.0, 0.0, 0.0]));
    All.extend(Rows(
        &Target,
        "b",
        "thermal calibration",
        Some(vec![0.0, 1.0, 0.0]),
    ));
    for Vector in [
        vec![0.0; 3],
        vec![1.0; 2],
        vec![f32::NAN, 0.0, 1.0],
        vec![f32::INFINITY, 0.0, 1.0],
    ] {
        let mut Bad = All[0].clone();
        Bad.Vector = Some(Vector);
        assert!(Index.Upsert(&Target, &[Bad]).await.is_err());
    }
    Index.Upsert(&Target, &All).await.unwrap();
    let mut Wrong = Manifest(&All);
    Wrong[0].1 = Digest(b"different");
    assert!(Index.Snapshot(&Target, &Wrong).await.is_err());
    let Snapshot = Index.Snapshot(&Target, &Manifest(&All)).await.unwrap();
    drop(Index);
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    let Query = CandidateQuery::Dense {
        Vector: vec![0.9, 0.1, 0.0],
        Fingerprint: Target.Spec.Embedding.as_ref().unwrap().Fingerprint.clone(),
    };
    let Found = Index
        .Candidates(&Snapshot, &Query, &CandidateFilter::default(), 2)
        .await
        .unwrap();
    assert_eq!(Found[0].Chunk.Source.SourceId, "a");
    let Filter = CandidateFilter {
        SourceIds: vec!["b".into()],
        ..Default::default()
    };
    let Found = Index
        .Candidates(&Snapshot, &Query, &Filter, 2)
        .await
        .unwrap();
    assert_eq!(Found.len(), 1);
    assert_eq!(Found[0].Chunk.Source.SourceId, "b");
    let Stale = CandidateQuery::Dense {
        Vector: vec![1.0, 0.0, 0.0],
        Fingerprint: Digest(b"model-v2"),
    };
    assert!(
        Index
            .Candidates(&Snapshot, &Stale, &CandidateFilter::default(), 2)
            .await
            .is_err()
    );
    assert!(
        Index
            .Candidates(&Snapshot, &Query, &CandidateFilter::default(), 1001)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn MetadataCountsTowardBatchResourceLimits() {
    let Dir = tempfile::tempdir().unwrap();
    let Target = Target("metadata", false);
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    let mut Batch = Vec::new();
    for Index in 0..65 {
        let mut Row = Rows(&Target, &format!("source-{Index}"), "tiny", None).remove(0);
        Row.Chunk.HeadingPath = vec!["x".repeat(4096); 16];
        Batch.push(Row);
    }
    // Reject before allocating Arrow arrays or opening a table. Text alone is 260 bytes.
    assert_eq!(
        Index.Upsert(&Target, &Batch).await.unwrap_err().Code,
        "Memory.IndexInvalid"
    );
}

#[tokio::test]
async fn InspectionRejectsMissingOrCorruptDerivedManifests() {
    let Dir = tempfile::tempdir().unwrap();
    let Target = Target("corruption", false);
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    Index.Create(&Target).await.unwrap();
    let Rows = Rows(&Target, "doc", "immutable original evidence", None);
    Index.Upsert(&Target, &Rows).await.unwrap();
    let Snapshot = Index.Snapshot(&Target, &Manifest(&Rows)).await.unwrap();
    Index.Verify(&Snapshot).await.unwrap();
    let mut Wrong = Snapshot.clone();
    Wrong.ManifestDigest = Digest(b"wrong");
    assert!(Index.Verify(&Wrong).await.is_err());
    let Table = Target.TableName(&Index.Identity());
    drop(Index);
    let Versions = Dir.path().join(format!("{Table}.lance/_versions"));
    let mut Count = 0;
    for Entry in std::fs::read_dir(Versions).unwrap() {
        let Path = Entry.unwrap().path();
        if Path.is_file() {
            std::fs::write(Path, b"corrupt index manifest").unwrap();
            Count += 1;
        }
    }
    assert!(Count > 0);
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    assert!(Index.Verify(&Snapshot).await.is_err());
    Index.Remove(&Target).await.unwrap();
    assert!(Index.Verify(&Snapshot).await.is_err());
    Index.Remove(&Target).await.unwrap();
}

#[tokio::test]
async fn FrozenVersionIsOneFragmentAndRemovalDiscardsItsCachedHandle() {
    let Dir = tempfile::tempdir().unwrap();
    let Target = Target("compaction", false);
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    let Lexical = |Text: &str| CandidateQuery::Lexical(Text.into());
    Index.Create(&Target).await.unwrap();
    let mut First = Vec::new();
    for (Id, Text) in [
        ("a", "Aldebaran rises"),
        ("b", "Betelgeuse dims"),
        ("c", "Capella sets"),
    ] {
        let Batch = Rows(&Target, Id, Text, None);
        Index.Upsert(&Target, &Batch).await.unwrap();
        First.extend(Batch);
    }
    let Before = Index.Snapshot(&Target, &Manifest(&First)).await.unwrap();
    let Stored = lancedb::connect(Dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap()
        .open_table(Target.TableName(&Index.Identity()))
        .version(Before.Version)
        .execute()
        .await
        .unwrap();
    assert_eq!(
        Stored.stats().await.unwrap().fragment_stats.num_fragments,
        1
    );
    drop(Stored);
    let Found = Index
        .Candidates(
            &Before,
            &Lexical("Betelgeuse"),
            &CandidateFilter::default(),
            5,
        )
        .await
        .unwrap();
    assert_eq!(Found[0].Chunk.Source.SourceId, "b");

    Index.Remove(&Target).await.unwrap();
    assert!(
        Index
            .Candidates(
                &Before,
                &Lexical("Betelgeuse"),
                &CandidateFilter::default(),
                5
            )
            .await
            .is_err()
    );
    // The rebuilt table reuses the name and reaches the same version number.
    Index.Create(&Target).await.unwrap();
    let mut Second = Vec::new();
    for (Id, Text) in [
        ("d", "Deneb climbs"),
        ("e", "Electra fades"),
        ("f", "Fomalhaut sinks"),
    ] {
        let Batch = Rows(&Target, Id, Text, None);
        Index.Upsert(&Target, &Batch).await.unwrap();
        Second.extend(Batch);
    }
    let After = Index.Snapshot(&Target, &Manifest(&Second)).await.unwrap();
    assert_eq!(After.Version, Before.Version);
    let Found = Index
        .Candidates(&After, &Lexical("Electra"), &CandidateFilter::default(), 5)
        .await
        .unwrap();
    assert_eq!(Found[0].Chunk.Source.SourceId, "e");
    assert!(
        Index
            .Candidates(
                &After,
                &Lexical("Betelgeuse"),
                &CandidateFilter::default(),
                5
            )
            .await
            .unwrap()
            .is_empty()
    );
    Index.Verify(&After).await.unwrap();
}

#[tokio::test]
async fn ALineageWritesOnlyWhatChangedAndKeepsItsEarlierVersionsWhole() {
    let Dir = tempfile::tempdir().unwrap();
    let First = Target("lineage", true);
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    let Vector = |X: f32| Some(vec![X, 1.0, 0.5]);
    Index.Create(&First).await.unwrap();
    let Kept = Rows(&First, "kept", "Aldebaran rises", Vector(0.1));
    let Replaced = Rows(&First, "replaced", "Betelgeuse dims", Vector(0.2));
    let All = [Kept.clone(), Replaced.clone()].concat();
    assert!(
        Index
            .Reconcile(&First, &Manifest(&All))
            .await
            .unwrap()
            .is_empty()
    );
    Index.Upsert(&First, &All).await.unwrap();
    let Before = Index.Snapshot(&First, &Manifest(&All)).await.unwrap();

    let Second = IndexTarget {
        Generation: Digest(b"generation-b"),
        Lineage: Some(First.Generation.clone()),
        ..First.clone()
    };
    assert_eq!(
        Second.TableName(&Index.Identity()),
        First.TableName(&Index.Identity())
    );
    let Added = Rows(&Second, "added", "Capella sets", Vector(0.3));
    let Next = [Kept.clone(), Added.clone()].concat();
    let Stored = Index.Reconcile(&Second, &Manifest(&Next)).await.unwrap();
    assert_eq!(
        Stored,
        Kept.iter()
            .map(|Row| Row.Chunk.Id.clone())
            .collect::<Vec<_>>()
    );
    Index.Upsert(&Second, &Added).await.unwrap();
    let After = Index.Snapshot(&Second, &Manifest(&Next)).await.unwrap();
    assert!(After.Version > Before.Version);
    for (Snapshot, Word, Expected) in [
        (&After, "Capella", Some("added")),
        (&After, "Aldebaran", Some("kept")),
        (&After, "Betelgeuse", None),
        (&Before, "Betelgeuse", Some("replaced")),
        (&Before, "Capella", None),
    ] {
        let Found = Index
            .Candidates(
                Snapshot,
                &CandidateQuery::Lexical(Word.into()),
                &CandidateFilter::default(),
                5,
            )
            .await
            .unwrap();
        assert_eq!(
            Found.first().map(|Hit| Hit.Chunk.Source.SourceId.as_str()),
            Expected,
            "{Word}"
        );
    }
    Index.Verify(&Before).await.unwrap();
    Index.Verify(&After).await.unwrap();
}

#[tokio::test]
async fn TheEmbeddedEngineDeclaresTheIdentityStoredIndexesAreNamedBy() {
    let Dir = tempfile::tempdir().unwrap();
    let Index = EmbeddedIndex::Open(Dir.path()).await.unwrap();
    let Identity = Index.Identity();
    // Table names digest this identity: a silent change would orphan every index.
    for (Dense, Fingerprint, Table) in [
        (
            false,
            "d4a6ec54b17c00201b71b72a37c890713ab4ce6e1feabe864f03213895fb10fb",
            "g_3e8ed7babff42057e2940ba88b43393f95990c071383da99a4fbeb764d41494f",
        ),
        (
            true,
            "3a052afbb8e83a97f7fa2d84b18c05482eefda6ddfb82eb66979a384c194b518",
            "g_8d298c9924b3d9f7e40fba974929ce35918b9f05dd8b5ab2ccf2711ed1291b3c",
        ),
    ] {
        let Target = Target("space-a", Dense);
        assert_eq!(Target.Spec.Fingerprint(&Identity), Fingerprint);
        assert_eq!(Target.TableName(&Identity), Table);
        Index.Create(&Target).await.unwrap();
        assert!(Dir.path().join(format!("{Table}.lance")).is_dir());
    }
}
