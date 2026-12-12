//! Embedded derived memory index; original evidence and authorization remain in the archive.
#[cfg(panic = "abort")]
compile_error!(
    "The embedded index requires panic=unwind to isolate corrupt-index decoder failures"
);
use ArmillaryProtocol::MemoryChunkRef;
use ArmillaryServerPorts::{Digest, Fault, MemoryIndexContracts::*, Result};
use arrow_array::{
    Array, FixedSizeListArray, Float32Array, RecordBatch, RecordBatchIterator, StringArray,
    types::Float32Type,
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use futures_util::{FutureExt, TryStreamExt};
use lance_index::scalar::FullTextSearchQuery;
use lancedb::{
    Table,
    connection::Connection,
    index::{Index, scalar::FtsIndexBuilder},
    query::{ExecutableQuery, QueryBase, Select},
    table::{CompactionOptions, Duration, OptimizeAction, OptimizeOptions},
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
    sync::Arc,
};
use tokio::sync::Mutex;

mod Chunker;
mod Code;
pub use Chunker::StructureChunker;
pub use Code::{CodeChunker, CodeLanguage, IdentifierWords};

/// The embedded storage engine and format this crate is built against.
pub const Engine: &str = "lancedb@0.41.0/lance@14.0.2";
/// The full-text analysis every table of this engine is created with.
pub const Tokenizer: &str = "icu/split@14.0.2/lower/no-stem/no-stop/no-fold";
/// The distance every vector column of this engine is searched with.
pub const Metric: &str = "Cosine";

fn Identity() -> EngineIdentity {
    EngineIdentity {
        Engine: Engine.into(),
        Tokenizer: Tokenizer.into(),
        Metric: Metric.into(),
    }
}
fn TableName(Target: &IndexTarget) -> String {
    Target.TableName(&Identity())
}

pub struct EmbeddedIndex {
    Database: Connection,
    /// Handles of frozen versions, keyed by table name and version. A table
    /// name digests the space, generation and specification, and a version
    /// never changes, so an entry stays valid until its table is removed.
    Frozen: Mutex<HashMap<(String, u64), Table>>,
}
/// Fragments a table may accumulate before they are merged into one.
const FragmentCount: usize = 16;
/// Minutes a version that no longer serves queries stays on disk, which is
/// longer than any query that still reads it.
const VersionMinutes: i64 = 60;
/// Rows one deletion names.
const DeletionRows: usize = 500;
fn Failure(Error: impl std::fmt::Display) -> Fault {
    Fault::New("Memory.IndexStorage", Error.to_string())
}
impl EmbeddedIndex {
    /// A filesystem directory only. Neither connection URIs nor engine credentials
    /// are accepted from recipes, filters or network requests.
    pub async fn Open(Root: &Path) -> Result<Self> {
        tokio::fs::create_dir_all(Root).await.map_err(Failure)?;
        let Root = tokio::fs::canonicalize(Root).await.map_err(Failure)?;
        let Uri = Root
            .to_str()
            .ok_or_else(|| Invalid("Index directory is not UTF-8"))?;
        let Database = lancedb::connect(Uri).execute().await.map_err(Failure)?;
        Ok(Self {
            Database,
            Frozen: Mutex::new(HashMap::new()),
        })
    }
    /// The handle queries use for a frozen snapshot, opened from storage once.
    async fn Frozen(&self, Snapshot: &IndexSnapshot) -> Result<Table> {
        Snapshot.Target.Validate()?;
        let Key = (TableName(&Snapshot.Target), Snapshot.Version);
        if let Some(Table) = self.Frozen.lock().await.get(&Key) {
            return Ok(Table.clone());
        }
        self.Reopen(Snapshot).await
    }
    /// Reads the frozen version from storage and makes it the handle queries
    /// use, so verification always inspects what is persisted.
    async fn Reopen(&self, Snapshot: &IndexSnapshot) -> Result<Table> {
        let Table = self.Table(&Snapshot.Target, Some(Snapshot.Version)).await?;
        let Name = TableName(&Snapshot.Target);
        let mut Frozen = self.Frozen.lock().await;
        // A lineage gains a version with every generation; only the newest
        // versions are worth keeping open.
        Frozen.retain(|(Table, Version), _| {
            *Table != Name || Version.saturating_add(8) > Snapshot.Version
        });
        Frozen.insert((Name, Snapshot.Version), Table.clone());
        drop(Frozen);
        Ok(Table)
    }
    async fn Table(&self, Target: &IndexTarget, Version: Option<u64>) -> Result<Table> {
        Target.Validate()?;
        let mut Open = self.Database.open_table(TableName(Target));
        if let Some(Version) = Version {
            Open = Open.version(Version);
        }
        let Table = Open.execute().await.map_err(Failure)?;
        if Table.schema().await.map_err(Failure)?.as_ref() != Schema(Target).as_ref() {
            return Err(Invalid(
                "Persisted index schema differs from generation specification",
            ));
        }
        Ok(Table)
    }
}
/// Column names of an index table. A mixed-case column is quoted with
/// backticks wherever it appears in a filter expression.
const RowDigest: &str = "rowDigest";
const SourceIdColumn: &str = "sourceId";
fn Schema(Target: &IndexTarget) -> Arc<Schema> {
    let mut Fields = [
        "id",
        RowDigest,
        SourceIdColumn,
        "kind",
        "actor",
        "reference",
        "text",
    ]
    .map(|Name| Field::new(Name, DataType::Utf8, false))
    .to_vec();
    if let Some(Embedding) = &Target.Spec.Embedding {
        Fields.push(Field::new(
            "vector",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                Embedding.Dimensions as i32,
            ),
            false,
        ));
    }
    Arc::new(Schema::new_with_metadata(
        Fields,
        HashMap::from([
            (
                "armillary.spec".into(),
                Target.Spec.Fingerprint(&Identity()),
            ),
            ("armillary.generation".into(), Target.Lineage().to_owned()),
            (
                "armillary.space".into(),
                ArmillaryServerPorts::StableJson::ToString(&Target.Space).expect("space identity"),
            ),
        ]),
    ))
}
fn TextColumn<'a>(Batch: &'a RecordBatch, Name: &str) -> Result<&'a StringArray> {
    Batch
        .column_by_name(Name)
        .and_then(|Column| Column.as_any().downcast_ref())
        .ok_or_else(|| Invalid(format!("Missing or incompatible index column: {Name}")))
}
fn EnumName(Value: &impl serde::Serialize) -> String {
    serde_json::to_value(Value)
        .expect("enum")
        .as_str()
        .expect("enum string")
        .to_owned()
}
// Values are SQL literals, never identifiers or raw expressions. Public filters
// are typed and bounded, and every generation physically belongs to one space.
fn Literal(Value: &str) -> String {
    format!("'{}'", Value.replace('\'', "''"))
}
fn Predicate(Filter: &CandidateFilter) -> String {
    let mut Parts = vec!["true".to_owned()];
    if !Filter.SourceIds.is_empty() {
        Parts.push(format!(
            "`{SourceIdColumn}` IN ({})",
            Filter
                .SourceIds
                .iter()
                .map(|SourceId| Literal(SourceId))
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if let Some(Kind) = &Filter.Kind {
        Parts.push(format!("kind = {}", Literal(&EnumName(Kind))));
    }
    if let Some(Actor) = &Filter.Actor {
        Parts.push(format!("actor = {}", Literal(&EnumName(Actor))));
    }
    Parts.join(" AND ")
}

impl EmbeddedIndex {
    async fn CreateInner(&self, Target: &IndexTarget) -> Result<()> {
        Target.Validate()?;
        match self
            .Database
            .create_empty_table(TableName(Target), Schema(Target))
            .execute()
            .await
        {
            Ok(_) | Err(lancedb::Error::TableAlreadyExists { .. }) => {
                self.Table(Target, None).await?;
                Ok(())
            }
            Err(Error) => Err(Failure(Error)),
        }
    }
    async fn UpsertInner(&self, Target: &IndexTarget, Rows: &[IndexRow]) -> Result<()> {
        Target.Validate()?;
        if Rows.is_empty() || Rows.len() > ArmillaryServerPorts::Limits::MemoryIndexBatchRows {
            return Err(Invalid(format!(
                "Index batch must contain 1 to {} chunks",
                ArmillaryServerPorts::Limits::MemoryIndexBatchRows
            )));
        }
        let mut Ids = HashSet::new();
        let mut Bytes = 0;
        for Row in Rows {
            Row.Validate(Target)?;
            Bytes += ArmillaryServerPorts::StableJson::ToVec(Row)
                .map_err(Invalid)?
                .len();
            if Bytes > ArmillaryServerPorts::Limits::MemoryIndexBatchBytes
                || !Ids.insert(&Row.Chunk.Id)
            {
                return Err(Invalid(
                    "Index batch exceeds byte bound or contains duplicate chunk identities",
                ));
            }
        }
        let Schema = Schema(Target);
        let Values: [Vec<String>; 7] = [
            Rows.iter().map(|Row| Row.Chunk.Id.clone()).collect(),
            Rows.iter().map(IndexRow::Digest).collect(),
            Rows.iter()
                .map(|Row| Row.Chunk.Source.SourceId.clone())
                .collect(),
            Rows.iter().map(|Row| EnumName(&Row.Kind)).collect(),
            Rows.iter().map(|Row| EnumName(&Row.Actor)).collect(),
            Rows.iter()
                .map(|Row| {
                    ArmillaryServerPorts::StableJson::ToString(&Row.Chunk).expect("reference")
                })
                .collect(),
            Rows.iter().map(IndexRow::SearchText).collect(),
        ];
        let mut Columns: Vec<Arc<dyn Array>> = Values
            .into_iter()
            .map(|Values| Arc::new(StringArray::from(Values)) as Arc<dyn Array>)
            .collect();
        if let Some(Embedding) = &Target.Spec.Embedding {
            let Vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                Rows.iter().map(|Row| {
                    Some(
                        Row.Vector
                            .as_ref()
                            .expect("validated vector")
                            .iter()
                            .copied()
                            .map(Some),
                    )
                }),
                Embedding.Dimensions as i32,
            );
            Columns.push(Arc::new(Vectors));
        }
        let Batch = RecordBatch::try_new(Schema.clone(), Columns).map_err(Failure)?;
        let Reader = RecordBatchIterator::new(vec![Ok(Batch)], Schema);
        let Table = self.Table(Target, None).await?;
        let mut Merge = Table.merge_insert(&["id"]);
        Merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        Merge.execute(Box::new(Reader)).await.map_err(Failure)?;
        Ok(())
    }
    /// The rows stored under the target's table, as chunk IDs and row digests.
    async fn Rows(Table: &Table, Limit: usize) -> Result<BTreeMap<String, String>> {
        let mut Stream = Table
            .query()
            .select(Select::Columns(vec!["id".into(), RowDigest.into()]))
            .execute()
            .await
            .map_err(Failure)?;
        let mut Rows = BTreeMap::new();
        while let Some(Batch) = Stream.try_next().await.map_err(Failure)? {
            let Ids = TextColumn(&Batch, "id")?;
            let Hashes = TextColumn(&Batch, RowDigest)?;
            for Index in 0..Batch.num_rows() {
                if Rows.len() >= Limit
                    || Ids.is_null(Index)
                    || Hashes.is_null(Index)
                    || !IsDigest(Ids.value(Index))
                    || !IsDigest(Hashes.value(Index))
                    || Rows
                        .insert(Ids.value(Index).to_owned(), Hashes.value(Index).to_owned())
                        .is_some()
                {
                    return Err(Invalid("Persisted index manifest is invalid"));
                }
            }
        }
        Ok(Rows)
    }
    /// The rows a lineage holds, as pairs of chunk ID and row digest; none when
    /// it holds no index yet.
    pub async fn Stored(&self, Target: &IndexTarget) -> Result<Vec<(String, String)>> {
        Guarded(async {
            Target.Validate()?;
            match self.Database.open_table(TableName(Target)).execute().await {
                Err(lancedb::Error::TableNotFound { .. }) => return Ok(vec![]),
                Err(Error) => return Err(Failure(Error)),
                Ok(_) => {}
            }
            let Table = self.Table(Target, None).await?;
            Ok(
                Self::Rows(&Table, 2 * ArmillaryServerPorts::Limits::MemoryIndexRows)
                    .await?
                    .into_iter()
                    .collect(),
            )
        })
        .await
    }
    /// Removes every index except those of `targets`.
    pub async fn Retain(&self, Targets: &[IndexTarget]) -> Result<()> {
        Guarded(async {
            let Kept: HashSet<String> = Targets.iter().map(TableName).collect();
            let Names = self
                .Database
                .table_names()
                .execute()
                .await
                .map_err(Failure)?;
            for Name in Names.into_iter().filter(|Name| !Kept.contains(Name)) {
                self.Frozen
                    .lock()
                    .await
                    .retain(|(Table, _), _| *Table != Name);
                self.Database
                    .drop_table(&Name, &[])
                    .await
                    .map_err(Failure)?;
            }
            Ok(())
        })
        .await
    }
    async fn ReconcileInner(
        &self,
        Target: &IndexTarget,
        Expected: &[(String, String)],
    ) -> Result<Vec<String>> {
        let Table = self.Table(Target, None).await?;
        // The newest version stays, whatever its age: the published one.
        Table
            .optimize(OptimizeAction::Prune {
                older_than: Some(Duration::minutes(VersionMinutes)),
                delete_unverified: None,
                error_if_tagged_old_versions: None,
            })
            .await
            .map_err(Failure)?;
        let Expected: HashMap<&str, &str> = Expected
            .iter()
            .map(|(Id, Hash)| (Id.as_str(), Hash.as_str()))
            .collect();
        // A crash can leave rows of an unfinished generation beside the
        // published ones, so the table may hold more than one generation may.
        let Stored = Self::Rows(&Table, 2 * ArmillaryServerPorts::Limits::MemoryIndexRows).await?;
        let (Kept, Stale): (Vec<_>, Vec<_>) = Stored
            .into_iter()
            .partition(|(Id, Hash)| Expected.get(Id.as_str()) == Some(&Hash.as_str()));
        for Chunk in Stale.chunks(DeletionRows) {
            let Ids = Chunk
                .iter()
                .map(|(Id, _)| Literal(Id))
                .collect::<Vec<_>>()
                .join(",");
            Table
                .delete(format!("id IN ({Ids})").as_str())
                .await
                .map_err(Failure)?;
        }
        Ok(Kept.into_iter().map(|(Id, _)| Id).collect())
    }
    async fn SnapshotInner(
        &self,
        Target: &IndexTarget,
        Expected: &[(String, String)],
    ) -> Result<IndexSnapshot> {
        if Expected.len() > ArmillaryServerPorts::Limits::MemoryIndexRows
            || Expected
                .iter()
                .any(|(Id, Hash)| !IsDigest(Id) || !IsDigest(Hash))
        {
            return Err(Invalid(
                "Index manifest exceeds row bounds or has invalid hashes",
            ));
        }
        let ExpectedMap: BTreeMap<_, _> = Expected.iter().cloned().collect();
        if ExpectedMap.len() != Expected.len() {
            return Err(Invalid("Duplicate manifest chunk identity"));
        }
        let Table = self.Table(Target, None).await?;
        if Table.count_rows(None).await.map_err(Failure)? != Expected.len() {
            return Err(Invalid(
                "Persisted index row count differs from expected manifest",
            ));
        }
        if !Expected.is_empty() {
            let Indexed = Table
                .list_indices()
                .await
                .map_err(Failure)?
                .iter()
                .any(|Index| Index.columns == ["text"]);
            // Every upsert batch leaves its own fragment and every query scans
            // the frozen version, so fragments are merged when the table is
            // first built and again when many have accumulated.
            let Fragments = Table
                .stats()
                .await
                .map_err(Failure)?
                .fragment_stats
                .num_fragments;
            if !Indexed || Fragments > FragmentCount {
                Table
                    .optimize(OptimizeAction::Compact {
                        options: CompactionOptions::default(),
                        remap_options: None,
                    })
                    .await
                    .map_err(Failure)?;
            }
            if Indexed {
                // Adds the rows written since to the full-text index.
                Table
                    .optimize(OptimizeAction::Index(OptimizeOptions::default()))
                    .await
                    .map_err(Failure)?;
            } else {
                Table
                    .create_index(
                        &["text"],
                        Index::FTS(
                            FtsIndexBuilder::default()
                                .base_tokenizer("icu/split".into())
                                .lower_case(true)
                                .stem(false)
                                .remove_stop_words(false)
                                .ascii_folding(false)
                                .max_token_length(None)
                                .with_position(true),
                        ),
                    )
                    .execute()
                    .await
                    .map_err(Failure)?;
            }
        }
        let Version = Table.version().await.map_err(Failure)?;
        Table.checkout(Version).await.map_err(Failure)?;
        let Actual = Self::Rows(&Table, Expected.len()).await?;
        if Actual != ExpectedMap {
            return Err(Invalid(
                "Persisted index manifest differs from expected chunks",
            ));
        }
        Ok(IndexSnapshot {
            Target: Target.clone(),
            Version,
            Rows: Expected.len() as u64,
            ManifestDigest: Digest(
                &ArmillaryServerPorts::StableJson::ToVec(&Actual).expect("manifest"),
            ),
        })
    }
    async fn VerifyInner(&self, Snapshot: &IndexSnapshot) -> Result<()> {
        if Snapshot.Rows > ArmillaryServerPorts::Limits::MemoryIndexRows as u64
            || Snapshot.Version == 0
            || !IsDigest(&Snapshot.ManifestDigest)
        {
            return Err(Invalid("Invalid frozen index manifest"));
        }
        let Table = self.Reopen(Snapshot).await?;
        if Table.count_rows(None).await.map_err(Failure)? != Snapshot.Rows as usize {
            return Err(Invalid("Frozen index row count changed"));
        }
        let Actual = Self::Rows(&Table, Snapshot.Rows as usize).await?;
        if Digest(&ArmillaryServerPorts::StableJson::ToVec(&Actual).map_err(Invalid)?)
            != Snapshot.ManifestDigest
        {
            return Err(Invalid("Frozen index manifest digest changed"));
        }
        if Snapshot.Rows > 0 {
            self.CandidatesInner(
                Snapshot,
                &CandidateQuery::Lexical("ArmillaryIndexHealth".into()),
                &CandidateFilter::default(),
                1,
            )
            .await?;
            if let Some(Embedding) = &Snapshot.Target.Spec.Embedding {
                let mut Vector = vec![0.0; Embedding.Dimensions];
                Vector[0] = 1.0;
                self.CandidatesInner(
                    Snapshot,
                    &CandidateQuery::Dense {
                        Vector,
                        Fingerprint: Embedding.Fingerprint.clone(),
                    },
                    &CandidateFilter::default(),
                    1,
                )
                .await?;
            }
        }
        Ok(())
    }
    async fn CandidatesInner(
        &self,
        Snapshot: &IndexSnapshot,
        Query: &CandidateQuery,
        Filter: &CandidateFilter,
        Limit: usize,
    ) -> Result<Vec<IndexCandidate>> {
        Filter.Validate()?;
        if !(1..=ArmillaryServerPorts::Limits::MemoryCandidates).contains(&Limit) {
            return Err(Invalid(format!(
                "Candidate count must be between 1 and {}",
                ArmillaryServerPorts::Limits::MemoryCandidates
            )));
        }
        let Table = self.Frozen(Snapshot).await?;
        let Select = Select::Columns(vec!["reference".into()]);
        let Predicate = Predicate(Filter);
        let (mut Stream, ScoreName, Dense) = match Query {
            CandidateQuery::Lexical(Text) => {
                if Text.trim().is_empty() || Text.len() > 8192 {
                    return Err(Invalid("Lexical query is empty or exceeds byte limit"));
                }
                if Snapshot.Rows == 0 {
                    return Ok(vec![]);
                }
                let Fts = FullTextSearchQuery::new(Text.clone())
                    .with_column("text".into())
                    .map_err(Failure)?;
                (
                    Table
                        .query()
                        .full_text_search(Fts)
                        .only_if(Predicate)
                        .select(Select)
                        .limit(Limit)
                        .execute()
                        .await
                        .map_err(Failure)?,
                    "_score",
                    false,
                )
            }
            CandidateQuery::Dense {
                Vector,
                Fingerprint,
            } => {
                let Embedding = Snapshot.Target.Spec.Embedding.as_ref().ok_or_else(|| {
                    Fault::New(
                        "Memory.VectorUnavailable",
                        "Generation has no embedding capability",
                    )
                })?;
                if &Embedding.Fingerprint != Fingerprint {
                    return Err(Invalid(
                        "Query embedding fingerprint differs from generation",
                    ));
                }
                ValidateVector(Vector, Embedding.Dimensions)?;
                if Snapshot.Rows == 0 {
                    return Ok(vec![]);
                }
                // Exact filtered cosine search is the bounded baseline. ANN may
                // replace this only with measured recall and a new spec identity.
                (
                    Table
                        .vector_search(Vector.as_slice())
                        .map_err(Failure)?
                        .column("vector")
                        .distance_type(lancedb::DistanceType::Cosine)
                        .bypass_vector_index()
                        .only_if(Predicate)
                        .select(Select)
                        .limit(Limit)
                        .execute()
                        .await
                        .map_err(Failure)?,
                    "_distance",
                    true,
                )
            }
        };
        let mut Out = Vec::new();
        while let Some(Batch) = Stream.try_next().await.map_err(Failure)? {
            let Refs = TextColumn(&Batch, "reference")?;
            let Scores = Batch
                .column_by_name(ScoreName)
                .and_then(|Column| Column.as_any().downcast_ref::<Float32Array>())
                .ok_or_else(|| Invalid("Index result has no numeric score"))?;
            for Index in 0..Batch.num_rows() {
                if Out.len() >= Limit
                    || Refs.is_null(Index)
                    || Scores.is_null(Index)
                    || !Scores.value(Index).is_finite()
                {
                    return Err(Invalid(
                        "Index result exceeds bounds or contains invalid values",
                    ));
                }
                let Chunk: MemoryChunkRef =
                    serde_json::from_str(Refs.value(Index)).map_err(Invalid)?;
                if Chunk.Source.Space != Snapshot.Target.Space {
                    return Err(Invalid("Index result belongs to a different space"));
                }
                let Score = Scores.value(Index) as f64;
                Out.push(IndexCandidate {
                    Chunk,
                    Score: if Dense { 1.0 - Score } else { Score },
                });
            }
        }
        Out.sort_by(|Left, Right| {
            Right
                .Score
                .total_cmp(&Left.Score)
                .then_with(|| Left.Chunk.Id.cmp(&Right.Chunk.Id))
        });
        Ok(Out)
    }
    async fn RemoveInner(&self, Target: &IndexTarget) -> Result<()> {
        Target.Validate()?;
        let Name = TableName(Target);
        self.Frozen
            .lock()
            .await
            .retain(|(Table, _), _| *Table != Name);
        match self.Database.drop_table(&Name, &[]).await {
            Ok(()) | Err(lancedb::Error::TableNotFound { .. }) => Ok(()),
            Err(Error) => Err(Failure(Error)),
        }
    }
}

// Lance 14.0.2's manifest decoder can panic on malformed footer offsets.
// Derived data corruption must become a failed/rebuildable index, not terminate
// the Host's maintenance task. Keep this boundary around every engine operation.
async fn Guarded<T>(Future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    std::panic::AssertUnwindSafe(Future)
        .catch_unwind()
        .await
        .map_err(|_| {
            Fault::New(
                "Memory.IndexStorage",
                "Embedded index rejected corrupt data while unwinding",
            )
        })?
}
#[async_trait]
impl MemoryIndexEngine for EmbeddedIndex {
    fn Identity(&self) -> EngineIdentity {
        Identity()
    }
    async fn Create(&self, Target: &IndexTarget) -> Result<()> {
        Guarded(self.CreateInner(Target)).await
    }
    async fn Upsert(&self, Target: &IndexTarget, Rows: &[IndexRow]) -> Result<()> {
        Guarded(self.UpsertInner(Target, Rows)).await
    }
    async fn Reconcile(
        &self,
        Target: &IndexTarget,
        Expected: &[(String, String)],
    ) -> Result<Vec<String>> {
        Guarded(self.ReconcileInner(Target, Expected)).await
    }
    async fn Snapshot(
        &self,
        Target: &IndexTarget,
        Expected: &[(String, String)],
    ) -> Result<IndexSnapshot> {
        Guarded(self.SnapshotInner(Target, Expected)).await
    }
    async fn Candidates(
        &self,
        Snapshot: &IndexSnapshot,
        Query: &CandidateQuery,
        Filter: &CandidateFilter,
        Limit: usize,
    ) -> Result<Vec<IndexCandidate>> {
        Guarded(self.CandidatesInner(Snapshot, Query, Filter, Limit)).await
    }
    async fn Verify(&self, Snapshot: &IndexSnapshot) -> Result<()> {
        Guarded(self.VerifyInner(Snapshot)).await
    }
    async fn Remove(&self, Target: &IndexTarget) -> Result<()> {
        Guarded(self.RemoveInner(Target)).await
    }
}
