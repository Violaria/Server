use super::*;

/// A fault as an HTTP response. The Protocol's fault registry alone decides
/// the status and whether the request may be repeated.
pub struct ApiError(pub(crate) Fault);
impl From<Fault> for ApiError {
    fn from(value: Fault) -> Self {
        Self(value)
    }
}
/// Faults of the internal class describe the server's own state. Their text
/// and parameters go to the server log under `requestId`; the client receives
/// the code alone.
pub(crate) fn withholdInternal(mut fault: Fault, requestId: &str) -> Fault {
    if ClassifyFault(&fault.code) == FaultClass::Internal {
        eprintln!(
            "{requestId} {}: {} {}",
            fault.code, fault.message, fault.params
        );
        fault.message = "The server could not complete the operation".into();
        *fault.params = json!({});
    }
    fault
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let requestId = id();
        let fault = withholdInternal(self.0, &requestId);
        let error = fault.errorInfo(requestId);
        let status = StatusCode::from_u16(FaultHttpStatus(&error.class))
            .expect("Protocol fault registry has valid HTTP statuses");
        (status, Json(json!({"error":error}))).into_response()
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    async fn answer(fault: Fault) -> (u16, Value) {
        let response = ApiError(fault).into_response();
        let status = response.status().as_u16();
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }
    #[tokio::test]
    async fn nativeRecipeRejectionsAreDistinctFromUnknownModelTransportResults() {
        for code in [
            "model.profileUnsupported",
            "model.catalogRevision",
            "model.requestHeader",
            "model.parameterType",
        ] {
            let (status, _) = answer(Fault::new(code, "Invalid local configuration")).await;
            assert_eq!(status, 400);
        }
        for code in [
            "model.http",
            "model.transport",
            "model.remoteError",
            "model.idleTimeout",
        ] {
            let (status, _) = answer(Fault::new(code, "Upstream outcome is uncertain")).await;
            assert_eq!(status, 502);
        }
        let (status, _) = answer(Fault::new("storage.db", "Write could not be confirmed")).await;
        assert_eq!(status, 500);
    }
    #[tokio::test]
    async fn statusClassAndRetryabilityFollowTheRegistryForEveryCode() {
        for code in [
            "auth.required",
            "auth.csrf",
            "session.notFound",
            "run.active",
            "request.tooLarge",
            "protocol.unsupportedVersion",
            "server.stopping",
            "trigger.busy",
            "request.timeout",
            "model.http",
            "request.invalid",
        ] {
            let (status, value) = answer(Fault::new(code, "fixture")).await;
            assert_eq!(status, FaultHttpStatus(&ClassifyFault(code)), "{code}");
            assert_eq!(value["error"]["class"], json!(ClassifyFault(code)), "{code}");
            assert_eq!(value["error"]["retryable"], IsFaultRetryable(code), "{code}");
        }
        let (status, value) = answer(Fault::new("server.stopping", "fixture")).await;
        assert_eq!(status, 503);
        assert_eq!(value["error"]["retryable"], true);
    }
    #[tokio::test]
    async fn storageFaultTextStaysOnTheServer() {
        let fault = Fault::new("storage.db", "unable to open /srv/private/armillary.db")
            .param("path", json!("/srv/private"));
        let (status, value) = answer(fault).await;
        assert_eq!(status, 500);
        assert_eq!(value["error"]["code"], "storage.db");
        assert!(!value.to_string().contains("/srv/private"));
        assert_eq!(value["error"]["params"], json!({}));
        // The class decides, whatever the code's prefix.
        for code in [
            "secret.storage",
            "server.panic",
            "artifact.corrupt",
            "task.join",
        ] {
            assert_eq!(ClassifyFault(code), FaultClass::Internal, "{code}");
            let (_, value) = answer(Fault::new(code, "private detail")).await;
            assert_eq!(value["error"]["code"], code);
            assert!(!value.to_string().contains("private detail"), "{code}");
        }
        // Other faults keep the text their producer wrote.
        let (_, value) = answer(Fault::new("request.invalid", "field x")).await;
        assert!(value.to_string().contains("field x"));
    }
    #[tokio::test]
    async fn privateStorageFailureCannotBeReportedAsADefiniteWriteRejection() {
        let unavailable = Fault::new("secret.storage", "Credential storage is unavailable");
        assert_eq!(answer(unavailable).await.0, 500);
        let changed = Fault::new("secret.revisionConflict", "Changed revision");
        assert_eq!(answer(changed).await.0, 409);
    }
}
