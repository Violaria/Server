//! A database written before schema step 4 opens with its bindings, frozen
//! snapshots and Run requests in the client API contract.
use ArmillaryProtocol::*;
use ArmillaryStore::{SessionTerms, Store};
use serde_json::json;

fn snapshot() -> SessionSnapshot {
    serde_json::from_value(json!({
        "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":1024,"timeoutSeconds":10}},
        "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":32768,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
        "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://localhost:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},
        "prompts":{},"toolDefinitions":[]
    }))
    .unwrap()
}

/// Puts the stored values back in the form schema 3 wrote and removes
/// what step 4 added.
const BEFORE_CLIENT_API: &str = "
CREATE TABLE artifactsBefore (
  Id TEXT PRIMARY KEY,
  SessionId TEXT NOT NULL REFERENCES Sessions (Id),
  Sha256 TEXT NOT NULL,
  Size INTEGER NOT NULL,
  Body TEXT NOT NULL
);
INSERT INTO artifactsBefore (Id, SessionId, Sha256, Size, Body)
SELECT Id, SessionId, Sha256, Size,
  json_set(json_remove(Body, '$.owner'), '$.ownerSessionId', json_extract(Body, '$.owner.id'))
FROM Artifacts;
DROP TABLE Artifacts;
ALTER TABLE artifactsBefore RENAME TO Artifacts;
DROP TABLE PrincipalKeys;
DROP TABLE Principals;
DROP TABLE ModelCallEvents;
DROP TABLE ModelCalls;
ALTER TABLE Triggers DROP COLUMN PrincipalId;
ALTER TABLE Sessions DROP COLUMN PrincipalId;
ALTER TABLE Sessions DROP COLUMN Controls;
ALTER TABLE Sessions DROP COLUMN Model;
ALTER TABLE Sessions DROP COLUMN Lifetime;
UPDATE Configs SET Body = replace(Body, '\"providerModel\"', '\"model\"');
UPDATE Configs SET Body = json_set(Body, '$.recipe.runOverridePaths', json('[\"/top_k\"]')) WHERE Kind='bindings';
UPDATE Sessions SET Snapshot = replace(Snapshot, '\"providerModel\"', '\"model\"');
UPDATE Runs SET Request = json_set(Request, '$.modelOverrides', json('{\"parameters\":{\"top_k\":3}}')),
  Snapshot = replace(Snapshot, '\"providerModel\"', '\"model\"');
ALTER TABLE Sessions DROP COLUMN Archived; DROP TABLE RemoteExecutions; DROP INDEX WorktreeHolder;
ALTER TABLE Sessions DROP COLUMN WorktreeId;
DROP TABLE Worktrees;
DROP TRIGGER JobAdmissionClearedOnStateChange;
ALTER TABLE Jobs DROP COLUMN Admission;
DROP TABLE JobInteractions;
DROP TABLE JobBindings;
PRAGMA user_version=3;
";

/// Removes what schema step 5 added: its triggers, views and tables.
async fn dropAttention(pool: &sqlx::SqlitePool) {
    for kind in ["trigger", "view", "table"] {
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT Name FROM sqlite_master WHERE type=? AND Name LIKE 'attention%'",
        )
        .bind(kind)
        .fetch_all(pool)
        .await
        .unwrap();
        for name in names {
            sqlx::raw_sql(&format!("DROP {kind} {name}"))
                .execute(pool)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn bindingsSnapshotsAndRunRequestsTakeTheClientApiShape() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store
        .publishConfig(
            "bindings",
            0,
            json!({"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":32768,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
        )
        .await
        .unwrap();
    store
        .createSession("s", "w", &snapshot(), &SessionTerms::persistent())
        .await
        .unwrap();
    let request: RunRequest = serde_json::from_value(json!({"input":"hello"})).unwrap();
    let (run, _) = store.acceptRun("s", "first", &request).await.unwrap();
    let artifact = store
        .publishArtifact("s", b"kept", "text/plain", json!({}))
        .await
        .unwrap();
    store.close().await;

    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.path().join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::raw_sql(include_str!("Support/laterSchema.sql"))
        .execute(&pool)
        .await
        .unwrap();
    dropAttention(&pool).await;
    sqlx::raw_sql(BEFORE_CLIENT_API)
        .execute(&pool)
        .await
        .unwrap();
    let former: String = sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id='s'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(former.contains("\"model\":\"m\""));
    pool.close().await;

    let store = Store::open(dir.path()).await.unwrap();
    let binding = store.config("bindings", "b", 1).await.unwrap();
    assert_eq!(binding["providerModel"], "m");
    assert!(binding.get("model").is_none());
    assert!(binding["recipe"].get("runOverridePaths").is_none());
    assert_eq!(store.sessionSnapshot("s").await.unwrap(), snapshot());
    let view = store.session("s").await.unwrap();
    assert_eq!(view.lifetime, SessionLifetime::Persistent);
    assert_eq!(view.model, None);
    let restored = store.run(&run.id).await.unwrap();
    assert_eq!(restored.controls, None);
    assert_eq!(store.runSnapshot(&run.id).await.unwrap(), snapshot());
    let (kept, bytes) = store.artifact("s", &artifact.id).await.unwrap();
    assert_eq!(kept, artifact);
    assert_eq!(json!(kept.owner), json!({"kind":"session","id":"s"}));
    assert_eq!(bytes, b"kept");
}
