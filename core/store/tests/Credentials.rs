use ArmillaryProtocol::GatewayCredentialWrite;
use ArmillaryServerPorts::Credentials::CredentialProvider;
use ArmillaryStore::CredentialVault;
use serde_json::json;

fn Write(Operation: &str, Revision: u64, Value: &str) -> GatewayCredentialWrite {
    serde_json::from_value(json!({"OperationId":Operation,"ExpectedRevision":Revision,"SecretRef":"managed:account-a","Value":Value})).unwrap()
}
#[tokio::test]
async fn RotationIsConditionalAtomicAndOldReplayNeverRestoresAKey() {
    let Dir = tempfile::tempdir().unwrap();
    let Path = Dir.path().join("credentials");
    let Vault = CredentialVault::Open(&Path).await.unwrap();
    let First = Write("First", 0, "fixture-first");
    assert_eq!(Vault.Write(&First).await.unwrap().AppliedRevision, 1);
    assert_eq!(
        Vault.Value(&First.SecretRef).await.unwrap(),
        "fixture-first"
    );
    let Second = Write("Second", 1, "fixture-second");
    let (One, Two) = tokio::join!(Vault.Write(&Second), Vault.Write(&Second));
    assert_eq!(One.unwrap().AppliedRevision, 2);
    assert_eq!(Two.unwrap().AppliedRevision, 2);
    let Replay = Vault.Write(&First).await.unwrap();
    assert_eq!(Replay.AppliedRevision, 1);
    assert_eq!(Replay.Status.Revision, Some(2));
    assert_eq!(
        Vault.Value(&First.SecretRef).await.unwrap(),
        "fixture-second"
    );
    assert_eq!(
        Vault
            .Write(&Write("First", 0, "different"))
            .await
            .unwrap_err()
            .Code,
        "Secret.OperationConflict"
    );
    assert_eq!(
        Vault
            .Write(&Write("stale", 1, "third"))
            .await
            .unwrap_err()
            .Code,
        "Secret.RevisionConflict"
    );
    assert!(!format!("{First:?}").contains("fixture-first"));
    assert!(!serde_json::to_string(&Replay).unwrap().contains("fixture-"));
    Vault.Close().await;
    let Reopened = CredentialVault::Open(&Path).await.unwrap();
    assert_eq!(
        Reopened.Value(&First.SecretRef).await.unwrap(),
        "fixture-second"
    );
    assert_eq!(
        Reopened.Write(&First).await.unwrap().Status.Revision,
        Some(2)
    );
    Reopened.Close().await;
}
#[tokio::test]
async fn UnrelatedWritersDoNotOverwriteEachOtherAndExternalRefsAreReadOnly() {
    let Dir = tempfile::tempdir().unwrap();
    let Vault = CredentialVault::Open(&Dir.path().join("credentials"))
        .await
        .unwrap();
    let One = Write("one", 0, "First");
    let Two = Write("two", 0, "Second");
    let (First, Second) = tokio::join!(Vault.Write(&One), Vault.Write(&Two));
    assert_ne!(First.is_ok(), Second.is_ok());
    let Error = if First.is_err() {
        First.unwrap_err()
    } else {
        Second.unwrap_err()
    };
    assert_eq!(Error.Code, "Secret.RevisionConflict");
    for Reference in ["external-key", "managed:", "managed:../escape"] {
        let mut Bad = Write("bad", 0, "x");
        Bad.SecretRef = Reference.into();
        assert_eq!(Vault.Write(&Bad).await.unwrap_err().Code, "Secret.ReadOnly");
    }
    for Value in ["line\nbreak", " blank ", &"x".repeat(16385)] {
        assert_eq!(
            Vault
                .Write(&Write("Invalid", 1, Value))
                .await
                .unwrap_err()
                .Code,
            "Secret.Invalid"
        );
    }
    Vault.Close().await;
}
#[cfg(unix)]
#[tokio::test]
async fn VaultRejectsPublicPermissionsAndSymlinkLocations() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let Dir = tempfile::tempdir().unwrap();
    let Path = Dir.path().join("credentials");
    let Vault = CredentialVault::Open(&Path).await.unwrap();
    assert_eq!(
        std::fs::metadata(Path.join("credentials.sqlite3"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    Vault.Close().await;
    std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(CredentialVault::Open(&Path).await.is_err());
    symlink(&Path, Dir.path().join("link")).unwrap();
    assert!(
        CredentialVault::Open(&Dir.path().join("link"))
            .await
            .is_err()
    );
}

/// Polls `operation` until it has returned pending `polls` times, then drops it.
async fn AbandonAfter<T>(Operation: impl Future<Output = T>, Polls: usize) -> Option<T> {
    let mut Operation = std::pin::pin!(Operation);
    let mut Remaining = Polls;
    std::future::poll_fn(|Context| match Operation.as_mut().poll(Context) {
        std::task::Poll::Ready(Output) => std::task::Poll::Ready(Some(Output)),
        std::task::Poll::Pending => {
            Remaining -= 1;
            if Remaining == 0 {
                std::task::Poll::Ready(None)
            } else {
                std::task::Poll::Pending
            }
        }
    })
    .await
}

#[tokio::test]
async fn WriteAbandonedAtAnySuspensionLeavesTheVaultWritable() {
    let Dir = tempfile::tempdir().unwrap();
    let Vault = CredentialVault::Open(&Dir.path().join("credentials"))
        .await
        .unwrap();
    for Polls in 1..=16 {
        let Revision = Vault
            .Status("managed:account-a")
            .await
            .unwrap()
            .Revision
            .unwrap();
        let Abandoned = Write(&format!("abandoned-{Polls}"), Revision, "fixture-abandoned");
        AbandonAfter(Vault.Write(&Abandoned), Polls).await;
        let Revision = Vault
            .Status("managed:account-a")
            .await
            .unwrap()
            .Revision
            .unwrap();
        let Next = Write(&format!("next-{Polls}"), Revision, "fixture-next");
        let Receipt = tokio::time::timeout(std::time::Duration::from_secs(2), Vault.Write(&Next))
            .await
            .unwrap_or_else(|_| panic!("write after {Polls} polls did not finish"))
            .unwrap_or_else(|Fault| panic!("write after {Polls} polls: {}", Fault.Code));
        assert_eq!(Receipt.AppliedRevision, Revision + 1);
        assert_eq!(
            Vault.Value("managed:account-a").await.unwrap(),
            "fixture-next"
        );
    }
    Vault.Close().await;
    let Reopened = CredentialVault::Open(&Dir.path().join("credentials"))
        .await
        .unwrap();
    assert_eq!(
        Reopened.Value("managed:account-a").await.unwrap(),
        "fixture-next"
    );
    Reopened.Close().await;
}
