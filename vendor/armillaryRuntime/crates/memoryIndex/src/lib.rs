//! Embedded derived memory index; original evidence and authorization remain in the archive.
#[cfg(panic = "abort")]
compile_error!(
    "The embedded index requires panic=unwind to isolate corrupt-index decoder failures"
);
use ArmillaryCore::{Fault, Result, digest, MemoryIndexContracts::*};
use ArmillaryProtocol::MemoryChunkRef;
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
pub use Chunker::StructureChunker;

/// The embedded storage engine and format this crate is built against.
pub const ENGINE: &str = "lancedb@0.41.0/lance@14.0.2";
/// The full-text analysis every table of this engine is created with.
pub const TOKENIZER: &str = "icu/split@14.0.2/lower/no-stem/no-stop/no-fold";
/// The distance every vector column of this engine is searched with.
pub const METRIC: &str = "cosine";

fn identity() -> EngineIdentity {
    EngineIdentity {
        engine: ENGINE.into(),
        tokenizer: TOKENIZER.into(),
        metric: METRIC.into(),
    }
}
fn tableName(target: &IndexTarget) -> String {
    target.tableName(&identity())
}

pub struct EmbeddedIndex {
    database: Connection,
    /// Handles of frozen versions, keyed by table name and version. A table
    /// name digests the space, generation and specification, and a version
    /// never changes, so an entry stays valid until its table is removed.
    frozen: Mutex<HashMap<(String, u64), Table>>,
}
/// Fragments a table may accumulate before they are merged into one.
const FRAGMENTS: usize = 16;
/// Minutes a version that no longer serves queries stays on disk, which is
/// longer than any query that still reads it.
const VERSION_MINUTES: i64 = 60;
/// Rows one deletion names.
const DELETION_ROWS: usize = 500;
fn failure(error: impl std::fmt::Display) -> Fault {
    Fault::new("memory.indexStorage", error.to_string())
}
impl EmbeddedIndex {
    /// A filesystem directory only. Neither connection URIs nor engine credentials
    /// are accepted from recipes, filters or network requests.
    pub async fn open(root: &Path) -> Result<Self> {
        tokio::fs::create_dir_all(root).await.map_err(failure)?;
        let root = tokio::fs::canonicalize(root).await.map_err(failure)?;
        let uri = root
            .to_str()
            .ok_or_else(|| invalid("Index directory is not UTF-8"))?;
        let database = lancedb::connect(uri).execute().await.map_err(failure)?;
        Ok(Self {
            database,
            frozen: Mutex::new(HashMap::new()),
        })
    }
    /// The handle queries use for a frozen snapshot, opened from storage once.
    async fn frozen(&self, snapshot: &IndexSnapshot) -> Result<Table> {
        snapshot.target.validate()?;
        let key = (tableName(&snapshot.target), snapshot.version);
        if let Some(table) = self.frozen.lock().await.get(&key) {
            return Ok(table.clone());
        }
        self.reopen(snapshot).await
    }
    /// Reads the frozen version from storage and makes it the handle queries
    /// use, so verification always inspects what is persisted.
    async fn reopen(&self, snapshot: &IndexSnapshot) -> Result<Table> {
        let table = self.table(&snapshot.target, Some(snapshot.version)).await?;
        let name = tableName(&snapshot.target);
        let mut frozen = self.frozen.lock().await;
        // A lineage gains a version with every generation; only the newest
        // versions are worth keeping open.
        frozen.retain(|(table, version), _| {
            *table != name || version.saturating_add(8) > snapshot.version
        });
        frozen.insert((name, snapshot.version), table.clone());
        drop(frozen);
        Ok(table)
    }
    async fn table(&self, target: &IndexTarget, version: Option<u64>) -> Result<Table> {
        target.validate()?;
        let mut open = self.database.open_table(tableName(target));
        if let Some(version) = version {
            open = open.version(version);
        }
        let table = open.execute().await.map_err(failure)?;
        if table.schema().await.map_err(failure)?.as_ref() != schema(target).as_ref() {
            return Err(invalid(
                "Persisted index schema differs from generation specification",
            ));
        }
        Ok(table)
    }
}
/// Column names of an index table. A mixed-case column is quoted with
/// backticks wherever it appears in a filter expression.
const ROW_DIGEST: &str = "rowDigest";
const SOURCE_ID: &str = "sourceId";
fn schema(target: &IndexTarget) -> Arc<Schema> {
    let mut fields = [
        "id",
        ROW_DIGEST,
        SOURCE_ID,
        "kind",
        "actor",
        "reference",
        "text",
    ]
    .map(|name| Field::new(name, DataType::Utf8, false))
    .to_vec();
    if let Some(embedding) = &target.spec.embedding {
        fields.push(Field::new(
            "vector",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                embedding.dimensions as i32,
            ),
            false,
        ));
    }
    Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([
            (
                "armillary.spec".into(),
                target.spec.fingerprint(&identity()),
            ),
            ("armillary.generation".into(), target.lineage().to_owned()),
            (
                "armillary.space".into(),
                ArmillaryCore::StableJson::toString(&target.space).expect("space identity"),
            ),
        ]),
    ))
}
fn textColumn<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref())
        .ok_or_else(|| invalid(format!("Missing or incompatible index column: {name}")))
}
fn enumName(value: &impl serde::Serialize) -> String {
    serde_json::to_value(value)
        .expect("enum")
        .as_str()
        .expect("enum string")
        .to_owned()
}
// Values are SQL literals, never identifiers or raw expressions. Public filters
// are typed and bounded, and every generation physically belongs to one space.
fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
fn predicate(filter: &CandidateFilter) -> String {
    let mut parts = vec!["true".to_owned()];
    if !filter.sourceIds.is_empty() {
        parts.push(format!(
            "`{SOURCE_ID}` IN ({})",
            filter
                .sourceIds
                .iter()
                .map(|sourceId| literal(sourceId))
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if let Some(kind) = &filter.kind {
        parts.push(format!("kind = {}", literal(&enumName(kind))));
    }
    if let Some(actor) = &filter.actor {
        parts.push(format!("actor = {}", literal(&enumName(actor))));
    }
    parts.join(" AND ")
}

impl EmbeddedIndex {
    async fn createInner(&self, target: &IndexTarget) -> Result<()> {
        target.validate()?;
        match self
            .database
            .create_empty_table(tableName(target), schema(target))
            .execute()
            .await
        {
            Ok(_) | Err(lancedb::Error::TableAlreadyExists { .. }) => {
                self.table(target, None).await?;
                Ok(())
            }
            Err(error) => Err(failure(error)),
        }
    }
    async fn upsertInner(&self, target: &IndexTarget, rows: &[IndexRow]) -> Result<()> {
        target.validate()?;
        if rows.is_empty() || rows.len() > ArmillaryCore::Limits::MEMORY_INDEX_BATCH_ROWS {
            return Err(invalid(format!(
                "Index batch must contain 1 to {} chunks",
                ArmillaryCore::Limits::MEMORY_INDEX_BATCH_ROWS
            )));
        }
        let mut ids = HashSet::new();
        let mut bytes = 0;
        for row in rows {
            row.validate(target)?;
            bytes += ArmillaryCore::StableJson::toVec(row)
                .map_err(invalid)?
                .len();
            if bytes > ArmillaryCore::Limits::MEMORY_INDEX_BATCH_BYTES || !ids.insert(&row.chunk.id)
            {
                return Err(invalid(
                    "Index batch exceeds byte bound or contains duplicate chunk identities",
                ));
            }
        }
        let schema = schema(target);
        let values: [Vec<String>; 7] = [
            rows.iter().map(|row| row.chunk.id.clone()).collect(),
            rows.iter().map(IndexRow::digest).collect(),
            rows.iter()
                .map(|row| row.chunk.source.sourceId.clone())
                .collect(),
            rows.iter().map(|row| enumName(&row.kind)).collect(),
            rows.iter().map(|row| enumName(&row.actor)).collect(),
            rows.iter()
                .map(|row| ArmillaryCore::StableJson::toString(&row.chunk).expect("reference"))
                .collect(),
            rows.iter().map(IndexRow::searchText).collect(),
        ];
        let mut columns: Vec<Arc<dyn Array>> = values
            .into_iter()
            .map(|values| Arc::new(StringArray::from(values)) as Arc<dyn Array>)
            .collect();
        if let Some(embedding) = &target.spec.embedding {
            let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                rows.iter().map(|row| {
                    Some(
                        row.vector
                            .as_ref()
                            .expect("validated vector")
                            .iter()
                            .copied()
                            .map(Some),
                    )
                }),
                embedding.dimensions as i32,
            );
            columns.push(Arc::new(vectors));
        }
        let batch = RecordBatch::try_new(schema.clone(), columns).map_err(failure)?;
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        let table = self.table(target, None).await?;
        let mut merge = table.merge_insert(&["id"]);
        merge
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        merge.execute(Box::new(reader)).await.map_err(failure)?;
        Ok(())
    }
    /// The rows stored under the target's table, as chunk IDs and row digests.
    async fn rows(table: &Table, limit: usize) -> Result<BTreeMap<String, String>> {
        let mut stream = table
            .query()
            .select(Select::Columns(vec!["id".into(), ROW_DIGEST.into()]))
            .execute()
            .await
            .map_err(failure)?;
        let mut rows = BTreeMap::new();
        while let Some(batch) = stream.try_next().await.map_err(failure)? {
            let ids = textColumn(&batch, "id")?;
            let hashes = textColumn(&batch, ROW_DIGEST)?;
            for index in 0..batch.num_rows() {
                if rows.len() >= limit
                    || ids.is_null(index)
                    || hashes.is_null(index)
                    || !isDigest(ids.value(index))
                    || !isDigest(hashes.value(index))
                    || rows
                        .insert(ids.value(index).to_owned(), hashes.value(index).to_owned())
                        .is_some()
                {
                    return Err(invalid("Persisted index manifest is invalid"));
                }
            }
        }
        Ok(rows)
    }
    /// The rows a lineage holds, as pairs of chunk ID and row digest; none when
    /// it holds no index yet.
    pub async fn stored(&self, target: &IndexTarget) -> Result<Vec<(String, String)>> {
        guarded(async {
            target.validate()?;
            match self.database.open_table(tableName(target)).execute().await {
                Err(lancedb::Error::TableNotFound { .. }) => return Ok(vec![]),
                Err(error) => return Err(failure(error)),
                Ok(_) => {}
            }
            let table = self.table(target, None).await?;
            Ok(
                Self::rows(&table, 2 * ArmillaryCore::Limits::MEMORY_INDEX_ROWS)
                    .await?
                    .into_iter()
                    .collect(),
            )
        })
        .await
    }
    /// Removes every index except those of `targets`.
    pub async fn retain(&self, targets: &[IndexTarget]) -> Result<()> {
        guarded(async {
            let kept: HashSet<String> = targets.iter().map(tableName).collect();
            let names = self
                .database
                .table_names()
                .execute()
                .await
                .map_err(failure)?;
            for name in names.into_iter().filter(|name| !kept.contains(name)) {
                self.frozen
                    .lock()
                    .await
                    .retain(|(table, _), _| *table != name);
                self.database
                    .drop_table(&name, &[])
                    .await
                    .map_err(failure)?;
            }
            Ok(())
        })
        .await
    }
    async fn reconcileInner(
        &self,
        target: &IndexTarget,
        expected: &[(String, String)],
    ) -> Result<Vec<String>> {
        let table = self.table(target, None).await?;
        // The newest version stays, whatever its age: the published one.
        table
            .optimize(OptimizeAction::Prune {
                older_than: Some(Duration::minutes(VERSION_MINUTES)),
                delete_unverified: None,
                error_if_tagged_old_versions: None,
            })
            .await
            .map_err(failure)?;
        let expected: HashMap<&str, &str> = expected
            .iter()
            .map(|(id, hash)| (id.as_str(), hash.as_str()))
            .collect();
        // A crash can leave rows of an unfinished generation beside the
        // published ones, so the table may hold more than one generation may.
        let stored = Self::rows(&table, 2 * ArmillaryCore::Limits::MEMORY_INDEX_ROWS).await?;
        let (kept, stale): (Vec<_>, Vec<_>) = stored
            .into_iter()
            .partition(|(id, hash)| expected.get(id.as_str()) == Some(&hash.as_str()));
        for chunk in stale.chunks(DELETION_ROWS) {
            let ids = chunk
                .iter()
                .map(|(id, _)| literal(id))
                .collect::<Vec<_>>()
                .join(",");
            table
                .delete(format!("id IN ({ids})").as_str())
                .await
                .map_err(failure)?;
        }
        Ok(kept.into_iter().map(|(id, _)| id).collect())
    }
    async fn snapshotInner(
        &self,
        target: &IndexTarget,
        expected: &[(String, String)],
    ) -> Result<IndexSnapshot> {
        if expected.len() > ArmillaryCore::Limits::MEMORY_INDEX_ROWS
            || expected
                .iter()
                .any(|(id, hash)| !isDigest(id) || !isDigest(hash))
        {
            return Err(invalid(
                "Index manifest exceeds row bounds or has invalid hashes",
            ));
        }
        let expectedMap: BTreeMap<_, _> = expected.iter().cloned().collect();
        if expectedMap.len() != expected.len() {
            return Err(invalid("Duplicate manifest chunk identity"));
        }
        let table = self.table(target, None).await?;
        if table.count_rows(None).await.map_err(failure)? != expected.len() {
            return Err(invalid(
                "Persisted index row count differs from expected manifest",
            ));
        }
        if !expected.is_empty() {
            let indexed = table
                .list_indices()
                .await
                .map_err(failure)?
                .iter()
                .any(|index| index.columns == ["text"]);
            // Every upsert batch leaves its own fragment and every query scans
            // the frozen version, so fragments are merged when the table is
            // first built and again when many have accumulated.
            let fragments = table
                .stats()
                .await
                .map_err(failure)?
                .fragment_stats
                .num_fragments;
            if !indexed || fragments > FRAGMENTS {
                table
                    .optimize(OptimizeAction::Compact {
                        options: CompactionOptions::default(),
                        remap_options: None,
                    })
                    .await
                    .map_err(failure)?;
            }
            if indexed {
                // Adds the rows written since to the full-text index.
                table
                    .optimize(OptimizeAction::Index(OptimizeOptions::default()))
                    .await
                    .map_err(failure)?;
            } else {
                table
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
                    .map_err(failure)?;
            }
        }
        let version = table.version().await.map_err(failure)?;
        table.checkout(version).await.map_err(failure)?;
        let actual = Self::rows(&table, expected.len()).await?;
        if actual != expectedMap {
            return Err(invalid(
                "Persisted index manifest differs from expected chunks",
            ));
        }
        Ok(IndexSnapshot {
            target: target.clone(),
            version,
            rows: expected.len() as u64,
            manifestDigest: digest(&ArmillaryCore::StableJson::toVec(&actual).expect("manifest")),
        })
    }
    async fn verifyInner(&self, snapshot: &IndexSnapshot) -> Result<()> {
        if snapshot.rows > ArmillaryCore::Limits::MEMORY_INDEX_ROWS as u64
            || snapshot.version == 0
            || !isDigest(&snapshot.manifestDigest)
        {
            return Err(invalid("Invalid frozen index manifest"));
        }
        let table = self.reopen(snapshot).await?;
        if table.count_rows(None).await.map_err(failure)? != snapshot.rows as usize {
            return Err(invalid("Frozen index row count changed"));
        }
        let actual = Self::rows(&table, snapshot.rows as usize).await?;
        if digest(&ArmillaryCore::StableJson::toVec(&actual).map_err(invalid)?)
            != snapshot.manifestDigest
        {
            return Err(invalid("Frozen index manifest digest changed"));
        }
        if snapshot.rows > 0 {
            self.candidatesInner(
                snapshot,
                &CandidateQuery::Lexical("ArmillaryIndexHealth".into()),
                &CandidateFilter::default(),
                1,
            )
            .await?;
            if let Some(embedding) = &snapshot.target.spec.embedding {
                let mut vector = vec![0.0; embedding.dimensions];
                vector[0] = 1.0;
                self.candidatesInner(
                    snapshot,
                    &CandidateQuery::Dense {
                        vector,
                        fingerprint: embedding.fingerprint.clone(),
                    },
                    &CandidateFilter::default(),
                    1,
                )
                .await?;
            }
        }
        Ok(())
    }
    async fn candidatesInner(
        &self,
        snapshot: &IndexSnapshot,
        query: &CandidateQuery,
        filter: &CandidateFilter,
        limit: usize,
    ) -> Result<Vec<IndexCandidate>> {
        filter.validate()?;
        if !(1..=ArmillaryCore::Limits::MEMORY_CANDIDATES).contains(&limit) {
            return Err(invalid(format!(
                "Candidate count must be between 1 and {}",
                ArmillaryCore::Limits::MEMORY_CANDIDATES
            )));
        }
        let table = self.frozen(snapshot).await?;
        let select = Select::Columns(vec!["reference".into()]);
        let predicate = predicate(filter);
        let (mut stream, scoreName, dense) = match query {
            CandidateQuery::Lexical(text) => {
                if text.trim().is_empty() || text.len() > 8192 {
                    return Err(invalid("Lexical query is empty or exceeds byte limit"));
                }
                if snapshot.rows == 0 {
                    return Ok(vec![]);
                }
                let fts = FullTextSearchQuery::new(text.clone())
                    .with_column("text".into())
                    .map_err(failure)?;
                (
                    table
                        .query()
                        .full_text_search(fts)
                        .only_if(predicate)
                        .select(select)
                        .limit(limit)
                        .execute()
                        .await
                        .map_err(failure)?,
                    "_score",
                    false,
                )
            }
            CandidateQuery::Dense {
                vector,
                fingerprint,
            } => {
                let embedding = snapshot.target.spec.embedding.as_ref().ok_or_else(|| {
                    Fault::new(
                        "memory.vectorUnavailable",
                        "Generation has no embedding capability",
                    )
                })?;
                if &embedding.fingerprint != fingerprint {
                    return Err(invalid(
                        "Query embedding fingerprint differs from generation",
                    ));
                }
                validateVector(vector, embedding.dimensions)?;
                if snapshot.rows == 0 {
                    return Ok(vec![]);
                }
                // Exact filtered cosine search is the bounded baseline. ANN may
                // replace this only with measured recall and a new spec identity.
                (
                    table
                        .vector_search(vector.as_slice())
                        .map_err(failure)?
                        .column("vector")
                        .distance_type(lancedb::DistanceType::Cosine)
                        .bypass_vector_index()
                        .only_if(predicate)
                        .select(select)
                        .limit(limit)
                        .execute()
                        .await
                        .map_err(failure)?,
                    "_distance",
                    true,
                )
            }
        };
        let mut out = Vec::new();
        while let Some(batch) = stream.try_next().await.map_err(failure)? {
            let refs = textColumn(&batch, "reference")?;
            let scores = batch
                .column_by_name(scoreName)
                .and_then(|column| column.as_any().downcast_ref::<Float32Array>())
                .ok_or_else(|| invalid("Index result has no numeric score"))?;
            for index in 0..batch.num_rows() {
                if out.len() >= limit
                    || refs.is_null(index)
                    || scores.is_null(index)
                    || !scores.value(index).is_finite()
                {
                    return Err(invalid(
                        "Index result exceeds bounds or contains invalid values",
                    ));
                }
                let chunk: MemoryChunkRef =
                    serde_json::from_str(refs.value(index)).map_err(invalid)?;
                if chunk.source.space != snapshot.target.space {
                    return Err(invalid("Index result belongs to a different space"));
                }
                let score = scores.value(index) as f64;
                out.push(IndexCandidate {
                    chunk,
                    score: if dense { 1.0 - score } else { score },
                });
            }
        }
        out.sort_by(|left, right| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| left.chunk.id.cmp(&right.chunk.id))
        });
        Ok(out)
    }
    async fn removeInner(&self, target: &IndexTarget) -> Result<()> {
        target.validate()?;
        let name = tableName(target);
        self.frozen
            .lock()
            .await
            .retain(|(table, _), _| *table != name);
        match self.database.drop_table(&name, &[]).await {
            Ok(()) | Err(lancedb::Error::TableNotFound { .. }) => Ok(()),
            Err(error) => Err(failure(error)),
        }
    }
}

// Lance 14.0.2's manifest decoder can panic on malformed footer offsets.
// Derived data corruption must become a failed/rebuildable index, not terminate
// the Host's maintenance task. Keep this boundary around every engine operation.
async fn guarded<T>(future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    std::panic::AssertUnwindSafe(future)
        .catch_unwind()
        .await
        .map_err(|_| {
            Fault::new(
                "memory.indexStorage",
                "Embedded index rejected corrupt data while unwinding",
            )
        })?
}
#[async_trait]
impl MemoryIndexEngine for EmbeddedIndex {
    fn identity(&self) -> EngineIdentity {
        identity()
    }
    async fn create(&self, target: &IndexTarget) -> Result<()> {
        guarded(self.createInner(target)).await
    }
    async fn upsert(&self, target: &IndexTarget, rows: &[IndexRow]) -> Result<()> {
        guarded(self.upsertInner(target, rows)).await
    }
    async fn reconcile(
        &self,
        target: &IndexTarget,
        expected: &[(String, String)],
    ) -> Result<Vec<String>> {
        guarded(self.reconcileInner(target, expected)).await
    }
    async fn snapshot(
        &self,
        target: &IndexTarget,
        expected: &[(String, String)],
    ) -> Result<IndexSnapshot> {
        guarded(self.snapshotInner(target, expected)).await
    }
    async fn candidates(
        &self,
        snapshot: &IndexSnapshot,
        query: &CandidateQuery,
        filter: &CandidateFilter,
        limit: usize,
    ) -> Result<Vec<IndexCandidate>> {
        guarded(self.candidatesInner(snapshot, query, filter, limit)).await
    }
    async fn verify(&self, snapshot: &IndexSnapshot) -> Result<()> {
        guarded(self.verifyInner(snapshot)).await
    }
    async fn remove(&self, target: &IndexTarget) -> Result<()> {
        guarded(self.removeInner(target)).await
    }
}
