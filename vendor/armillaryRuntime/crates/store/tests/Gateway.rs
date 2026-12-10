use ArmillaryCore::Gateway::GatewayConfigurationStore;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::{Value, json};

fn reference(id: &str, revision: u64) -> VersionRef {
    VersionRef {
        id: id.into(),
        revision,
    }
}

fn request(operation: &str, kind: &str, value: Value) -> GatewayPublishRequest {
    serde_json::from_value(json!({"operationId":operation,"expectedRevision":value["revision"].as_u64().unwrap()-1,"configuration":{"kind":kind,"value":value}})).unwrap()
}

fn policy() -> Value {
    json!({"id":"local","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":30000,"maxQueued":32})
}

fn route(id: &str, aliases: &[&str]) -> Value {
    json!({"id":id,"revision":1,"enabled":true,"aliases":aliases,"strategy":"priority","policy":{"id":"local","revision":1},"requirements":{"capabilities":["chat"],"profiles":[],"continuationFormats":[]},"candidates":[{"id":"one","target":{"kind":"model","reference":{"id":"brain","revision":1}},"priority":0,"weight":1}]})
}

/// Publishes revisions 1 to `count` of each named instance.
async fn revisions(store: &Store, instances: &[(&str, u64)]) {
    for (id, count) in instances {
        for revision in 1..=*count {
            store.publishConfig("instances", revision - 1, json!({"id":id,"revision":revision,"driver":"vLLM","endpoint":"http://127.0.0.1:8000","resourceGroup":"gpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
        }
    }
}
async fn seed(store: &Store) {
    for id in ["account-one", "account-two"] {
        store.publishConfig("instances", 0, json!({"id":id,"revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:8000","secretRef":id,"resourceGroup":"gpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
    }
    store.publishConfig("bindings", 0, json!({"id":"brain","revision":1,"instance":{"id":"account-one","revision":1},"providerModel":"same-model","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{"provider_extension":{"preserved":true}},"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
    store
        .publishGatewayConfiguration(&request("policy", "policies", policy()))
        .await
        .unwrap();
}

#[tokio::test]
async fn replayIsExactAfterLaterRevisionsAndConflictingPayloadIsRejected() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    seed(&store).await;
    let first = request("first", "routes", route("main", &["brain"]));
    let mut configuration = store
        .subscribe(ArmillaryStore::Topic::GatewayConfiguration)
        .await
        .unwrap();
    let saved = store.publishGatewayConfiguration(&first).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), configuration.changed())
        .await
        .unwrap();
    let mut second = route("main", &["brain"]);
    second["revision"] = json!(2);
    second["enabled"] = json!(false);
    store
        .publishGatewayConfiguration(&request("second", "routes", second))
        .await
        .unwrap();
    // Disabling a route moves its head to the new revision.
    tokio::time::timeout(std::time::Duration::from_secs(3), configuration.changed())
        .await
        .unwrap();

    assert_eq!(
        store.publishGatewayConfiguration(&first).await.unwrap(),
        saved
    );
    assert!(!store.gatewayRouteNamed("brain").await.unwrap().enabled);
    let mut changed = first.clone();
    if let GatewayConfiguration::Routes(routeConfig) = &mut changed.configuration {
        routeConfig.value.enabled = false;
    }
    assert_eq!(
        store
            .publishGatewayConfiguration(&changed)
            .await
            .unwrap_err()
            .code,
        "gateway.operationConflict"
    );
    let mut stale = first;
    stale.operationId = "stale".into();
    assert_eq!(
        store
            .publishGatewayConfiguration(&stale)
            .await
            .unwrap_err()
            .code,
        "gateway.revisionConflict"
    );
    assert_eq!(
        store
            .gatewayConfiguration("routes", &reference("main", 1))
            .await
            .unwrap(),
        saved
    );
}

#[tokio::test]
async fn aliasCollisionRollsBackAllNamesAndRetiredAliasCannotBeHijacked() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    seed(&store).await;
    store
        .publishGatewayConfiguration(&request("a", "routes", route("primary", &["shared"])))
        .await
        .unwrap();
    let error = store
        .publishGatewayConfiguration(&request(
            "b",
            "routes",
            route("other", &["new-name", "shared"]),
        ))
        .await
        .unwrap_err();
    assert_eq!(error.code, "gateway.nameConflict");
    assert_eq!(
        store.gatewayRouteNamed("new-name").await.unwrap_err().code,
        "gateway.routeUnknown"
    );
    store
        .publishGatewayConfiguration(&request("c", "routes", route("new-name", &[])))
        .await
        .unwrap();
    let mut changed = route("primary", &[]);
    changed["revision"] = json!(2);
    store
        .publishGatewayConfiguration(&request("d", "routes", changed))
        .await
        .unwrap();
    assert_eq!(
        store.gatewayRouteNamed("shared").await.unwrap_err().code,
        "gateway.aliasRetired"
    );
    assert_eq!(
        store
            .publishGatewayConfiguration(&request("e", "routes", route("shared", &[])))
            .await
            .unwrap_err()
            .code,
        "gateway.nameConflict"
    );
}

#[tokio::test]
async fn conditionalPublicationSerializesIndependentStoreHandles() {
    let dir = tempfile::tempdir().unwrap();
    let firstStore = Store::open(dir.path()).await.unwrap();
    seed(&firstStore).await;
    let secondStore = Store::open(dir.path()).await.unwrap();
    let first = request("a", "routes", route("main", &["alias-a"]));
    let second = request("b", "routes", route("main", &["alias-b"]));
    let (left, right) = tokio::join!(
        firstStore.publishGatewayConfiguration(&first),
        secondStore.publishGatewayConfiguration(&second)
    );
    assert_ne!(left.is_ok(), right.is_ok());
    let error = if left.is_err() {
        left.unwrap_err()
    } else {
        right.unwrap_err()
    };
    assert_eq!(error.code, "gateway.revisionConflict");
}

#[tokio::test]
async fn sameEndpointAccountsRemainIndependentAndExplicitlyShareQuota() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    seed(&store).await;
    let quota = json!({"id":"upstream-account","revision":1,"enabled":true,"limits":[{"id":"hour","metric":"input","unit":"token","limit":"100000","periodSeconds":3600,"periodAnchorUnixMs":0,"timeZone":"Europe/London"}]});
    store
        .publishGatewayConfiguration(&request("quota", "quotas", quota))
        .await
        .unwrap();
    for id in ["account-one", "account-two"] {
        store.publishGatewayConfiguration(&request(id,"instancePolicies",json!({"id":id,"revision":1,"instance":{"id":id,"revision":1},"enabled":true,"quotaGroup":{"id":"upstream-account","revision":1}}))).await.unwrap();
    }
    let one = store
        .gatewayInstancePolicy(&reference("account-one", 1))
        .await
        .unwrap()
        .unwrap();
    let two = store
        .gatewayInstancePolicy(&reference("account-two", 1))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(one.instance, two.instance);
    assert_eq!(one.quotaGroup, two.quotaGroup);
    let mut rename = json!(one);
    rename["id"] = json!("another-policy");
    assert_eq!(
        store
            .publishGatewayConfiguration(&request("duplicate", "instancePolicies", rename))
            .await
            .unwrap_err()
            .code,
        "gateway.instanceConflict"
    );
}

#[tokio::test]
async fn instancePolicyFollowsItsInstanceToNewerRevisions() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    revisions(&store, &[("local", 3)]).await;
    let policy = |revision: u64, instance: u64| json!({"id":"local","revision":revision,"instance":{"id":"local","revision":instance},"enabled":true});
    store
        .publishGatewayConfiguration(&request("first", "instancePolicies", policy(1, 1)))
        .await
        .unwrap();
    store
        .publishGatewayConfiguration(&request("moved", "instancePolicies", policy(2, 2)))
        .await
        .unwrap();
    for revision in [1, 2, 3] {
        let found = store
            .gatewayInstancePolicy(&reference("local", revision))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.revision, 2, "instance revision {revision}");
    }
    assert_eq!(
        store
            .publishGatewayConfiguration(&request("back", "instancePolicies", policy(3, 1)))
            .await
            .unwrap_err()
            .code,
        "gateway.instanceConflict"
    );
    let other =
        json!({"id":"second","revision":1,"instance":{"id":"local","revision":2},"enabled":true});
    assert_eq!(
        store
            .publishGatewayConfiguration(&request("second", "instancePolicies", other))
            .await
            .unwrap_err()
            .code,
        "gateway.instanceConflict"
    );
}

#[tokio::test]
async fn priceFollowsItsInstanceToNewerRevisions() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    revisions(&store, &[("local", 2), ("remote", 2)]).await;
    let price = |revision: u64, instance: &str, at: u64| json!({"id":"input","revision":revision,"instance":{"id":instance,"revision":at},"metric":"input","unit":"token","currency":"USD","pricePerUnit":"0","effectiveFromUnixMs":0});
    for (name, body) in [
        ("first", price(1, "local", 1)),
        ("moved", price(2, "local", 2)),
    ] {
        store
            .publishGatewayConfiguration(&request(name, "prices", body))
            .await
            .unwrap();
    }
    for (name, body) in [
        ("back", price(3, "local", 1)),
        ("other", price(3, "remote", 2)),
    ] {
        assert_eq!(
            store
                .publishGatewayConfiguration(&request(name, "prices", body))
                .await
                .unwrap_err()
                .code,
            "gateway.invalid",
            "{name}"
        );
    }
}

#[tokio::test]
async fn consumersAreUniqueAndPinTheAcceptedRouteRevision() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    seed(&store).await;
    store
        .publishGatewayConfiguration(&request("route", "routes", route("main", &[])))
        .await
        .unwrap();
    let consumer = json!({"id":"main-binding","revision":1,"consumer":"agents:researcher/main","enabled":true,"route":{"id":"main","revision":1}});
    store
        .publishGatewayConfiguration(&request("consumer", "consumers", consumer.clone()))
        .await
        .unwrap();
    let mut duplicate = consumer;
    duplicate["id"] = json!("duplicate");
    assert_eq!(
        store
            .publishGatewayConfiguration(&request("conflict", "consumers", duplicate))
            .await
            .unwrap_err()
            .code,
        "gateway.consumerConflict"
    );
    assert_eq!(
        store
            .gatewayConsumer("agents:researcher/main")
            .await
            .unwrap()
            .unwrap()
            .route,
        reference("main", 1)
    );
    assert!(store.gatewayConsumer("undeclared").await.unwrap().is_none());
}

#[tokio::test]
async fn missingTargetsAndMixedCapabilitiesFailBeforePublishing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    seed(&store).await;
    let mut missing = route("main", &[]);
    missing["candidates"][0]["target"]["reference"]["id"] = json!("missing");
    assert_eq!(
        store
            .publishGatewayConfiguration(&request("bad", "routes", missing))
            .await
            .unwrap_err()
            .code,
        "gateway.targetMissing"
    );
    assert_eq!(
        store.gatewayRouteNamed("main").await.unwrap_err().code,
        "gateway.routeUnknown"
    );
    let mut mixed = route("main", &[]);
    mixed["candidates"].as_array_mut().unwrap().push(json!({"id":"embedding","target":{"kind":"capability","reference":{"id":"embed","revision":1},"capability":{"id":"text.embedding","revision":1}},"priority":1,"weight":1}));
    assert_eq!(
        store
            .publishGatewayConfiguration(&request("mixed", "routes", mixed))
            .await
            .unwrap_err()
            .code,
        "gateway.invalid"
    );
}

#[tokio::test]
async fn boundedLatestPagesBackupRestoreAndOperationReceiptsSurviveRestart() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("data")).await.unwrap();
    seed(&store).await;
    let first = request("first", "routes", route("alpha", &["alias"]));
    let saved = store.publishGatewayConfiguration(&first).await.unwrap();
    store
        .publishGatewayConfiguration(&request("second", "routes", route("beta", &[])))
        .await
        .unwrap();
    let query = GatewayConfigListRequest {
        kind: "routes".into(),
        limit: 1,
        afterId: None,
    };
    let page = store.gatewayConfigurations(&query).await.unwrap();
    assert_eq!(page.items, vec![saved.clone()]);
    assert_eq!(page.nextId.as_deref(), Some("alpha"));
    let page = store
        .gatewayConfigurations(&GatewayConfigListRequest {
            afterId: page.nextId,
            ..query.clone()
        })
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert!(page.nextId.is_none());
    assert!(
        store
            .gatewayConfigurations(&GatewayConfigListRequest {
                limit: 201,
                ..query
            })
            .await
            .is_err()
    );
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    store.close().await;
    let restored = dir.path().join("restored");
    Store::restore(&backup, &restored).await.unwrap();
    let store = Store::open(&restored).await.unwrap();
    assert_eq!(store.gatewayRouteNamed("alias").await.unwrap().id, "alpha");
    assert_eq!(
        store.publishGatewayConfiguration(&first).await.unwrap(),
        saved
    );
}

/// Returns a migrated database to schema 2, which named the instance policy
/// kind `instances`, with every stored body and operation receipt as that
/// schema wrote it.
const BEFORE_INSTANCE_POLICY_KIND: &str = "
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
CREATE TABLE formerVersions (
  Kind TEXT NOT NULL CHECK (Kind IN ('routes','policies','consumers','quotas','instances','prices')),
  Id TEXT NOT NULL,
  Revision INTEGER NOT NULL CHECK (Revision>0),
  Body TEXT NOT NULL,
  PRIMARY KEY (Kind, Id, Revision)
);
INSERT INTO formerVersions
SELECT CASE Kind WHEN 'instancePolicies' THEN 'instances' ELSE Kind END, Id, Revision,
  replace(Body, '\"kind\":\"instancePolicies\"', '\"kind\":\"instances\"')
FROM GatewayConfigVersions;
CREATE TABLE formerHeads (
  Kind TEXT NOT NULL,
  Id TEXT NOT NULL,
  Revision INTEGER NOT NULL,
  PRIMARY KEY (Kind, Id),
  FOREIGN KEY (Kind, Id, Revision) REFERENCES formerVersions (Kind, Id, Revision)
);
INSERT INTO formerHeads
SELECT CASE Kind WHEN 'instancePolicies' THEN 'instances' ELSE Kind END, Id, Revision
FROM GatewayConfigHeads;
DROP TABLE GatewayConfigHeads;
DROP TABLE GatewayConfigVersions;
ALTER TABLE formerVersions RENAME TO GatewayConfigVersions;
ALTER TABLE formerHeads RENAME TO GatewayConfigHeads;
UPDATE GatewayConfigOperations SET
  Request = replace(Request, '\"kind\":\"instancePolicies\"', '\"kind\":\"instances\"'),
  Response = replace(Response, '\"kind\":\"instancePolicies\"', '\"kind\":\"instances\"');
ALTER TABLE Sessions DROP COLUMN Archived; DROP TABLE RemoteExecutions; DROP INDEX WorktreeHolder;
ALTER TABLE Sessions DROP COLUMN WorktreeId;
DROP TABLE Worktrees;
DROP TRIGGER JobAdmissionClearedOnStateChange;
ALTER TABLE Jobs DROP COLUMN Admission;
DROP TABLE JobInteractions;
DROP TABLE JobBindings;
PRAGMA user_version=2;
";

#[tokio::test]
async fn instancePoliciesPublishedUnderTheFormerKindSurviveTheSchemaStep() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    seed(&store).await;
    let quota = json!({"id":"upstream-account","revision":1,"enabled":true,"limits":[{"id":"hour","metric":"input","unit":"token","limit":"100000","periodSeconds":3600,"periodAnchorUnixMs":0,"timeZone":"Europe/London"}]});
    store
        .publishGatewayConfiguration(&request("quota", "quotas", quota))
        .await
        .unwrap();
    let published = request(
        "account-one",
        "instancePolicies",
        json!({"id":"account-one","revision":1,"instance":{"id":"account-one","revision":1},"enabled":true,"quotaGroup":{"id":"upstream-account","revision":1}}),
    );
    store.publishGatewayConfiguration(&published).await.unwrap();
    store.close().await;
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.path().join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    // What schema step 5 added goes first: its triggers, views and tables.
    for kind in ["trigger", "view", "table"] {
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT Name FROM sqlite_master WHERE type=? AND Name LIKE 'attention%'",
        )
        .bind(kind)
        .fetch_all(&pool)
        .await
        .unwrap();
        for name in names {
            sqlx::raw_sql(&format!("DROP {kind} {name}"))
                .execute(&pool)
                .await
                .unwrap();
        }
    }
    sqlx::raw_sql(include_str!("Support/laterSchema.sql"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(BEFORE_INSTANCE_POLICY_KIND)
        .execute(&pool)
        .await
        .unwrap();
    let former: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM GatewayConfigHeads WHERE Kind='instances'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(former, 1);
    pool.close().await;

    let store = Store::open(dir.path()).await.unwrap();
    let policy = store
        .gatewayInstancePolicy(&reference("account-one", 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(policy.id, "account-one");
    let page = store
        .gatewayConfigurations(&GatewayConfigListRequest {
            kind: "instancePolicies".into(),
            afterId: None,
            limit: 10,
        })
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    // The receipt of the original publication answers its replay.
    assert_eq!(
        store.publishGatewayConfiguration(&published).await.unwrap(),
        published.configuration
    );
    let next = request(
        "account-one-2",
        "instancePolicies",
        json!({"id":"account-one","revision":2,"instance":{"id":"account-one","revision":1},"enabled":false}),
    );
    store.publishGatewayConfiguration(&next).await.unwrap();
    assert!(
        !store
            .gatewayInstancePolicy(&reference("account-one", 1))
            .await
            .unwrap()
            .unwrap()
            .enabled
    );
}
