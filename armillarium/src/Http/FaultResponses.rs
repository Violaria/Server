use super::*;

/// A fault as an HTTP response. The Protocol's fault registry alone decides
/// the status and whether the request may be repeated.
pub struct ApiError(pub(crate) Fault);
impl From<Fault> for ApiError {
    fn from(Value: Fault) -> Self {
        Self(Value)
    }
}
/// Faults of the internal class describe the server's own state. Their text
/// and parameters go to the server log under `requestId`; the client receives
/// the code alone.
pub(crate) fn WithholdInternal(mut Fault: Fault, RequestId: &str) -> Fault {
    if ClassifyFault(&Fault.Code) == FaultClass::Internal {
        eprintln!(
            "{RequestId} {}: {} {}",
            Fault.Code, Fault.Message, Fault.Params
        );
        Fault.Message = "The server could not complete the operation".into();
        *Fault.Params = json!({});
    }
    Fault
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let RequestId = Id();
        let Fault = WithholdInternal(self.0, &RequestId);
        let Error = Fault.ErrorInfo(RequestId);
        let Status = StatusCode::from_u16(FaultHttpStatus(&Error.Class))
            .expect("Protocol fault registry has valid HTTP statuses");
        (Status, Json(json!({"Error":Error}))).into_response()
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    async fn Answer(Fault: Fault) -> (u16, Value) {
        let Response = ApiError(Fault).into_response();
        let Status = Response.status().as_u16();
        let Body = axum::body::to_bytes(Response.into_body(), 4096)
            .await
            .unwrap();
        (Status, serde_json::from_slice(&Body).unwrap())
    }
    #[tokio::test]
    async fn NativeRecipeRejectionsAreDistinctFromUnknownModelTransportResults() {
        for Code in [
            "Model.ProfileUnsupported",
            "Model.CatalogRevision",
            "Model.RequestHeader",
            "Model.ParameterType",
        ] {
            let (Status, _) = Answer(Fault::New(Code, "Invalid local configuration")).await;
            assert_eq!(Status, 400);
        }
        for Code in [
            "Model.Http",
            "Model.Transport",
            "Model.RemoteError",
            "Model.IdleTimeout",
        ] {
            let (Status, _) = Answer(Fault::New(Code, "Upstream outcome is uncertain")).await;
            assert_eq!(Status, 502);
        }
        let (Status, _) = Answer(Fault::New(
            "Storage.Failure",
            "Write could not be confirmed",
        ))
        .await;
        assert_eq!(Status, 500);
    }
    #[tokio::test]
    async fn StatusClassAndRetryabilityFollowTheRegistryForEveryCode() {
        for Code in [
            "Auth.Required",
            "Auth.Csrf",
            "Session.NotFound",
            "Run.Active",
            "Request.TooLarge",
            "Protocol.UnsupportedVersion",
            "Server.Stopping",
            "Trigger.Busy",
            "Request.Timeout",
            "Model.Http",
            "Request.Invalid",
        ] {
            let (Status, Value) = Answer(Fault::New(Code, "Fixture")).await;
            assert_eq!(Status, FaultHttpStatus(&ClassifyFault(Code)), "{Code}");
            assert_eq!(
                Value["Error"]["Class"],
                json!(ClassifyFault(Code)),
                "{Code}"
            );
            assert_eq!(
                Value["Error"]["Retryable"],
                IsFaultRetryable(Code),
                "{Code}"
            );
        }
        let (Status, Value) = Answer(Fault::New("Server.Stopping", "Fixture")).await;
        assert_eq!(Status, 503);
        assert_eq!(Value["Error"]["Retryable"], true);
    }
    #[tokio::test]
    async fn StorageFaultTextStaysOnTheServer() {
        let Fault = Fault::New(
            "Storage.Failure",
            "unable to open /srv/private/armillary.db",
        )
        .Param("Path", json!("/srv/private"));
        let (Status, Value) = Answer(Fault).await;
        assert_eq!(Status, 500);
        assert_eq!(Value["Error"]["Code"], "Storage.Failure");
        assert!(!Value.to_string().contains("/srv/private"));
        assert_eq!(Value["Error"]["Params"], json!({}));
        // The class decides, whatever the code's prefix.
        for Code in [
            "Secret.Storage",
            "Server.Panic",
            "Artifact.Corrupt",
            "Task.Join",
        ] {
            assert_eq!(ClassifyFault(Code), FaultClass::Internal, "{Code}");
            let (_, Value) = Answer(Fault::New(Code, "private detail")).await;
            assert_eq!(Value["Error"]["Code"], Code);
            assert!(!Value.to_string().contains("private detail"), "{Code}");
        }
        // Other faults keep the text their producer wrote.
        let (_, Value) = Answer(Fault::New("Request.Invalid", "field x")).await;
        assert!(Value.to_string().contains("field x"));
    }
    #[tokio::test]
    async fn PrivateStorageFailureCannotBeReportedAsADefiniteWriteRejection() {
        let Unavailable = Fault::New("Secret.Storage", "Credential storage is unavailable");
        assert_eq!(Answer(Unavailable).await.0, 500);
        let Changed = Fault::New("Secret.RevisionConflict", "Changed revision");
        assert_eq!(Answer(Changed).await.0, 409);
    }
}
