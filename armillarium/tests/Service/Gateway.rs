use super::*;

#[tokio::test]
async fn ManagedCredentialsUseAuthenticatedPrivateReceiptsAndConditionalRotation() {
    let Fixture = Fixture::New(false).await;
    let Path = "/Api/V3/Gateway/Credentials/Write";
    let First = json!({"SecretRef":"managed:http-account","ExpectedRevision":0,"OperationId":"Create","Value":"http-key-never-returned"});
    for _ in 0..2 {
        let Response = Fixture
            .Request(reqwest::Method::POST, Path)
            .json(&First)
            .send()
            .await
            .unwrap();
        assert_eq!(Response.status(), StatusCode::OK);
        assert_eq!(Response.headers()[header::CACHE_CONTROL], "no-store");
        let Result: Value = Response.json().await.unwrap();
        ValidateDocument("GatewayCredentialReceipt", &Result).unwrap();
        assert_eq!(Result["AppliedRevision"], 1);
        assert!(!Result.to_string().contains("http-key-never-returned"));
    }
    let Second = json!({"SecretRef":"managed:http-account","ExpectedRevision":1,"OperationId":"rotate","Value":"rotated-key-never-returned"});
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, Path)
            .json(&Second)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let Old: Value = Fixture
        .Request(reqwest::Method::POST, Path)
        .json(&First)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Old["AppliedRevision"], 1);
    assert_eq!(Old["Status"]["Revision"], 2);
    let mut Stale = First.clone();
    Stale["OperationId"] = json!("different");
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, Path)
            .json(&Stale)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let mut Invalid = First;
    Invalid["unexpected"] = json!("key-must-not-be-echoed");
    let Response = Fixture
        .Request(reqwest::Method::POST, Path)
        .json(&Invalid)
        .send()
        .await
        .unwrap();
    assert_eq!(Response.status(), StatusCode::BAD_REQUEST);
    let Error = Response.text().await.unwrap();
    assert!(!Error.contains("key-must-not-be-echoed"));
    assert!(!Error.contains("http-key-never-returned"));
    assert!(Fixture.Model.Requests.lock().await.is_empty());
    Fixture.Stop().await;
}

#[tokio::test]
async fn GatewayManagementAuthenticatesEveryOperationAndMatchesEmbeddedResults() {
    let Fixture = Fixture::New(false).await;
    // A browser session without its CSRF token is refused on every operation.
    let Login = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Auth")
        .send()
        .await
        .unwrap();
    let Cookie = Login.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    for (Operation, _, _, _) in GatewayOperations {
        let Path = format!("/Api/V3/Gateway/{Operation}");
        assert_eq!(
            Fixture
                .Client
                .post(format!("{}{Path}", Fixture.Url))
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            Fixture
                .Client
                .post(format!("{}{Path}", Fixture.Url))
                .bearer_auth(&Fixture.Token)
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_IMPLEMENTED
        );
        assert_eq!(
            Fixture
                .Client
                .post(format!("{}{Path}", Fixture.Url))
                .header(header::COOKIE, &Cookie)
                .header("Armillary-Protocol", "3.0")
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    for (Operation, Input, Schema) in [
        (
            "Catalog/List",
            json!({"Kind":"Instances","Limit":1}),
            "GatewayCatalogPage",
        ),
        (
            "Rates/List",
            json!({"Offset":0,"Limit":50}),
            "GatewayRatePage",
        ),
        (
            "Rosters/List",
            json!({"Instance":{"Id":"local","Revision":1},"Limit":1}),
            "GatewayCatalogPage",
        ),
        (
            "Instances/Status",
            json!({"Instance":{"Id":"local","Revision":1}}),
            "GatewayInstanceStatus",
        ),
        (
            "Credentials/Status",
            json!({"SecretRef":"unconfigured"}),
            "GatewayCredentialStatus",
        ),
        (
            "Configurations/List",
            json!({"Kind":"Routes","Limit":2}),
            "GatewayConfigPage",
        ),
        (
            "Usage/Query",
            json!({"FromUnixMs":0,"UntilUnixMs":100,"Limit":2}),
            "GatewayUsagePage",
        ),
    ] {
        let Response = Fixture
            .Request(
                reqwest::Method::POST,
                &format!("/Api/V3/Gateway/{Operation}"),
            )
            .json(&Input)
            .send()
            .await
            .unwrap();
        assert_eq!(Response.status(), StatusCode::OK, "{Operation}");
        assert_eq!(Response.headers()[header::CACHE_CONTROL], "no-store");
        let Value: Value = Response.json().await.unwrap();
        ValidateDocument(Schema, &Value).unwrap();
        assert_eq!(
            Value,
            Fixture
                .Service
                .Host
                .GatewayOperation(&ArmillaryServerCore::Caller::LocalOwner, Operation, Input)
                .await
                .unwrap()
        );
    }
    assert!(Fixture.Model.Requests.lock().await.is_empty());
    Fixture.Stop().await;
}

#[tokio::test]
async fn GatewayPublicationErrorsLimitsAndNativeReadbackUseSharedContract() {
    let Fixture = Fixture::New(false).await;
    let Body = json!({"OperationId":"policy","ExpectedRevision":0,"Configuration":{"Kind":"Policies","Value":{
        "Id":"local-policy","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":30000,"MaxQueued":32}}});
    let Path = "/Api/V3/Gateway/Configurations/Publish";
    for _ in 0..2 {
        let Response = Fixture
            .Request(reqwest::Method::POST, Path)
            .json(&Body)
            .send()
            .await
            .unwrap();
        assert_eq!(Response.status(), StatusCode::OK);
        assert_eq!(
            Response.json::<Value>().await.unwrap(),
            Body["Configuration"]
        );
    }
    let mut Conflict = Body;
    Conflict["Configuration"]["Value"]["MaxQueued"] = json!(1);
    let Response = Fixture
        .Request(reqwest::Method::POST, Path)
        .json(&Conflict)
        .send()
        .await
        .unwrap();
    assert_eq!(Response.status(), StatusCode::CONFLICT);
    assert_eq!(
        Response.json::<Value>().await.unwrap()["Error"]["Code"],
        "Gateway.OperationConflict"
    );
    let Missing = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Gateway/Configurations/Read")
        .json(&json!({"Kind":"Routes","Reference":{"Id":"missing","Revision":1}}))
        .send()
        .await
        .unwrap();
    assert_eq!(Missing.status(), StatusCode::NOT_FOUND);
    let Invalid = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Gateway/Catalog/List")
        .json(&json!({"Kind":"Instances","Limit":201}))
        .send()
        .await
        .unwrap();
    assert_eq!(Invalid.status(), StatusCode::BAD_REQUEST);
    let Oversized = Fixture
        .Request(reqwest::Method::POST, Path)
        .json(&json!({"padding":"x".repeat(1_048_577)}))
        .send()
        .await
        .unwrap();
    assert_eq!(Oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let Origin = Fixture
        .Request(reqwest::Method::POST, Path)
        .header(header::ORIGIN, "https://untrusted.example")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(Origin.status(), StatusCode::FORBIDDEN);
    let mut Binding = Fixture
        .Service
        .Host
        .Config("Bindings", "brain", 1)
        .await
        .unwrap();
    Binding["Revision"] = json!(2);
    Binding["Parameters"] = json!({"temperature":0.3,"Stop":["end","finish"]});
    let Published = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Gateway/Catalog/Publish")
        .json(&json!({"ExpectedRevision":1,"Configuration":{"Kind":"Bindings","Value":Binding}}))
        .send()
        .await
        .unwrap();
    assert_eq!(Published.status(), StatusCode::OK);
    let Read = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Gateway/Catalog/Read")
        .json(&json!({"Kind":"Bindings","Reference":{"Id":"brain","Revision":2}}))
        .send()
        .await
        .unwrap();
    assert_eq!(Read.json::<Value>().await.unwrap()["Value"], Binding);
    Fixture.Stop().await;
}
