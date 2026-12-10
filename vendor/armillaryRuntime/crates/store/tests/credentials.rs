use armillaryCore::credentials::CredentialProvider;
use armillaryProtocol::GatewayCredentialWrite;
use armillaryStore::CredentialVault;
use serde_json::json;

fn write(operation: &str, revision: u64, value: &str) -> GatewayCredentialWrite {
    serde_json::from_value(json!({"operationId":operation,"expectedRevision":revision,"secretRef":"managed:account-a","value":value})).unwrap()
}
#[tokio::test]
async fn rotationIsConditionalAtomicAndOldReplayNeverRestoresAKey() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("credentials");
    let vault = CredentialVault::open(&path).await.unwrap();
    let first = write("first", 0, "fixture-first");
    assert_eq!(vault.write(&first).await.unwrap().appliedRevision, 1);
    assert_eq!(
        vault.value(&first.secretRef).await.unwrap(),
        "fixture-first"
    );
    let second = write("second", 1, "fixture-second");
    let (one, two) = tokio::join!(vault.write(&second), vault.write(&second));
    assert_eq!(one.unwrap().appliedRevision, 2);
    assert_eq!(two.unwrap().appliedRevision, 2);
    let replay = vault.write(&first).await.unwrap();
    assert_eq!(replay.appliedRevision, 1);
    assert_eq!(replay.status.revision, Some(2));
    assert_eq!(
        vault.value(&first.secretRef).await.unwrap(),
        "fixture-second"
    );
    assert_eq!(
        vault
            .write(&write("first", 0, "different"))
            .await
            .unwrap_err()
            .code,
        "secret.operationConflict"
    );
    assert_eq!(
        vault
            .write(&write("stale", 1, "third"))
            .await
            .unwrap_err()
            .code,
        "secret.revisionConflict"
    );
    assert!(!format!("{first:?}").contains("fixture-first"));
    assert!(!serde_json::to_string(&replay).unwrap().contains("fixture-"));
    vault.close().await;
    let reopened = CredentialVault::open(&path).await.unwrap();
    assert_eq!(
        reopened.value(&first.secretRef).await.unwrap(),
        "fixture-second"
    );
    assert_eq!(
        reopened.write(&first).await.unwrap().status.revision,
        Some(2)
    );
    reopened.close().await;
}
#[tokio::test]
async fn unrelatedWritersDoNotOverwriteEachOtherAndExternalRefsAreReadOnly() {
    let dir = tempfile::tempdir().unwrap();
    let vault = CredentialVault::open(&dir.path().join("credentials"))
        .await
        .unwrap();
    let one = write("one", 0, "first");
    let two = write("two", 0, "second");
    let (first, second) = tokio::join!(vault.write(&one), vault.write(&two));
    assert_ne!(first.is_ok(), second.is_ok());
    let error = if first.is_err() {
        first.unwrap_err()
    } else {
        second.unwrap_err()
    };
    assert_eq!(error.code, "secret.revisionConflict");
    for reference in ["external-key", "managed:", "managed:../escape"] {
        let mut bad = write("bad", 0, "x");
        bad.secretRef = reference.into();
        assert_eq!(vault.write(&bad).await.unwrap_err().code, "secret.readOnly");
    }
    for value in ["line\nbreak", " blank ", &"x".repeat(16385)] {
        assert_eq!(
            vault
                .write(&write("invalid", 1, value))
                .await
                .unwrap_err()
                .code,
            "secret.invalid"
        );
    }
    vault.close().await;
}
#[cfg(unix)]
#[tokio::test]
async fn vaultRejectsPublicPermissionsAndSymlinkLocations() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("credentials");
    let vault = CredentialVault::open(&path).await.unwrap();
    assert_eq!(
        std::fs::metadata(path.join("credentials.sqlite3"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    vault.close().await;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(CredentialVault::open(&path).await.is_err());
    symlink(&path, dir.path().join("link")).unwrap();
    assert!(
        CredentialVault::open(&dir.path().join("link"))
            .await
            .is_err()
    );
}

/// Polls `operation` until it has returned pending `polls` times, then drops it.
async fn abandonAfter<T>(operation: impl Future<Output = T>, polls: usize) -> Option<T> {
    let mut operation = std::pin::pin!(operation);
    let mut remaining = polls;
    std::future::poll_fn(|context| match operation.as_mut().poll(context) {
        std::task::Poll::Ready(output) => std::task::Poll::Ready(Some(output)),
        std::task::Poll::Pending => {
            remaining -= 1;
            if remaining == 0 {
                std::task::Poll::Ready(None)
            } else {
                std::task::Poll::Pending
            }
        }
    })
    .await
}

#[tokio::test]
async fn writeAbandonedAtAnySuspensionLeavesTheVaultWritable() {
    let dir = tempfile::tempdir().unwrap();
    let vault = CredentialVault::open(&dir.path().join("credentials"))
        .await
        .unwrap();
    for polls in 1..=16 {
        let revision = vault
            .status("managed:account-a")
            .await
            .unwrap()
            .revision
            .unwrap();
        let abandoned = write(&format!("abandoned-{polls}"), revision, "fixture-abandoned");
        abandonAfter(vault.write(&abandoned), polls).await;
        let revision = vault
            .status("managed:account-a")
            .await
            .unwrap()
            .revision
            .unwrap();
        let next = write(&format!("next-{polls}"), revision, "fixture-next");
        let receipt = tokio::time::timeout(std::time::Duration::from_secs(2), vault.write(&next))
            .await
            .unwrap_or_else(|_| panic!("write after {polls} polls did not finish"))
            .unwrap_or_else(|fault| panic!("write after {polls} polls: {}", fault.code));
        assert_eq!(receipt.appliedRevision, revision + 1);
        assert_eq!(
            vault.value("managed:account-a").await.unwrap(),
            "fixture-next"
        );
    }
    vault.close().await;
    let reopened = CredentialVault::open(&dir.path().join("credentials"))
        .await
        .unwrap();
    assert_eq!(
        reopened.value("managed:account-a").await.unwrap(),
        "fixture-next"
    );
    reopened.close().await;
}
