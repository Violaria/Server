use super::*;

async fn Archive(Fixture: &Fixture) -> Value {
    Fixture.Service.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "MemoryArchives",0,json!({"Id":"archive","Identity":{"Authority":Fixture.Service.Host.HostId,"SpaceId":"Project"},"Revision":1,"Scope":{"Kind":"Project","Key":"p"},"WorkspaceIds":["a"],"MaxSourceBytes":2097152,"MaxTotalBytes":8388608,"MaxVersions":100})).await.unwrap();
    json!({"Archive":{"Id":"archive","Revision":1},"WorkspaceId":"a"})
}
fn With(Access: &Value, Key: &str, Value: Value) -> Value {
    let mut Extended = Access.clone();
    Extended[Key] = Value;
    Extended
}
async fn Call(Fixture: &Fixture, Operation: &str, Body: &Value) -> Value {
    let Response = Fixture
        .Request(
            reqwest::Method::POST,
            &format!("/Api/V3/Memory/{Operation}"),
        )
        .json(Body)
        .send()
        .await
        .unwrap();
    let Status = Response.status();
    let Value: Value = Response.json().await.unwrap();
    assert!(Status.is_success(), "{Status}: {Value}");
    let Contract = MemoryOperations
        .iter()
        .find(|Row| Row.0 == Operation)
        .unwrap();
    ValidateDocument(Contract.2, &Value).unwrap();
    Value
}

#[tokio::test]
async fn MemoryRoutesRequireAuthVersionOriginCsrfAndCurrentArchiveScope() {
    let Fixture = Fixture::New(false).await;
    let Access = Archive(&Fixture).await;
    for (Path, _, _, _) in MemoryOperations {
        assert_eq!(
            Fixture
                .Client
                .post(format!("{}/Api/V3/Memory/{Path}", Fixture.Url))
                .json(&Access)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let Url = format!("{}/Api/V3/Memory/Captures/List", Fixture.Url);
    assert_eq!(
        Fixture
            .Client
            .post(&Url)
            .bearer_auth(&Fixture.Token)
            .json(&Access)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_IMPLEMENTED
    );
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, "/Api/V3/Memory/Captures/List")
            .header(header::ORIGIN, "http://untrusted.invalid")
            .json(&Access)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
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
        .to_owned();
    let Login: Value = Login.json().await.unwrap();
    let Request = || {
        Fixture
            .Client
            .post(&Url)
            .header(header::COOKIE, &Cookie)
            .header("Armillary-Protocol", "3.0")
            .json(&Access)
    };
    assert_eq!(
        Request().send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert!(
        Request()
            .header("X-CSRF-Token", Login["CsrfToken"].as_str().unwrap())
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let Denied = With(&Access, "WorkspaceId", json!("b"));
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, "/Api/V3/Memory/Captures/List")
            .json(&Denied)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut Latest = Fixture
        .Service
        .Config("MemoryArchives", "archive", 1)
        .await
        .unwrap();
    Latest["Revision"] = json!(2);
    Latest["WorkspaceIds"] = json!(["b"]);
    Fixture
        .Service
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "MemoryArchives",
            1,
            Latest,
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, "/Api/V3/Memory/Captures/List")
            .json(&Access)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    Fixture.Stop().await;
}

#[tokio::test]
async fn MemoryHttpAndEmbeddedShareReceiptsRecallAndTombstones() {
    let Fixture = Fixture::New(false).await;
    let Access = Archive(&Fixture).await;
    let Source = json!({"OperationId":"Import","SourceId":"port","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"note"},"MediaType":"text/plain","Content":"Relay port 7315. 中文原文。"});
    let Request = With(&Access, "Source", Source);
    let Imported = Call(&Fixture, "Sources/Import", &Request).await;
    assert_eq!(
        Fixture
            .Service
            .Host
            .MemoryOperation(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Sources/Import",
                Request.clone()
            )
            .await
            .unwrap(),
        Imported
    );
    let Inventory = With(&Access, "Page", json!({"Limit":100}));
    assert_eq!(
        Call(&Fixture, "Sources/List", &Inventory).await,
        Fixture
            .Service
            .Host
            .MemoryOperation(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Sources/List",
                Inventory
            )
            .await
            .unwrap()
    );
    let Rebuild=Call(&Fixture,"Indexes/Rebuild",&With(&Access,"Rebuild",json!({"OperationId":"build","Chunking":{"MaxBytes":128,"OverlapBytes":0,"MaxChunks":64}}))).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let Status = Call(&Fixture, "Indexes/List", &Access).await;
            if Status["PublishedId"] == Rebuild["Id"] {
                break;
            }
            assert!(
                !Status["Items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|Item| Item["State"] == "Failed"),
                "{Status}"
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    let Recall = With(
        &Access,
        "Recall",
        json!({"OperationId":"query","Query":"7315","Plan":{"LexicalCandidates":10,"DenseCandidates":0,"ResultLimit":5,"RankConstant":60,"LexicalWeight":1,"DenseWeight":0,"VectorFailure":"Error","RerankFailure":"Error","RerankCandidates":0,"ExpandParent":true,"NeighborChunks":0,"MaxEvidenceBytes":4096}}),
    );
    let Query = Call(&Fixture, "Queries/Recall", &Recall).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let Status = Call(
                &Fixture,
                "Queries/Status",
                &With(&Access, "QueryId", Query["Id"].clone()),
            )
            .await;
            if Status["State"] == "Ready" {
                break;
            }
            assert_ne!(Status["State"], "Failed", "{Status}");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    let Request = With(
        &Access,
        "Page",
        json!({"QueryId":Query["Id"],"Offset":0,"Limit":10}),
    );
    let Page = Call(&Fixture, "Queries/Page", &Request).await;
    assert_eq!(
        Page,
        Fixture
            .Service
            .Host
            .MemoryOperation(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Queries/Page",
                Request.clone()
            )
            .await
            .unwrap()
    );
    assert_eq!(Page["Items"].as_array().unwrap().len(), 1);
    let Cite = With(
        &Access,
        "Read",
        json!({"Citation":Page["Items"][0]["Citation"],"MaxBytes":4096}),
    );
    assert_eq!(
        Call(&Fixture, "Citations/Read", &Cite).await["Evidence"]["Content"],
        "Relay port 7315. 中文原文。"
    );
    Call(
        &Fixture,
        "Sources/Delete",
        &With(
            &Access,
            "Source",
            json!({"OperationId":"delete","SourceId":"port","ExpectedRevision":1}),
        ),
    )
    .await;
    assert!(
        Call(&Fixture, "Citations/Read", &Cite)
            .await
            .get("Evidence")
            .is_none()
    );
    assert!(
        Call(&Fixture, "Queries/Page", &Request).await["Items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(Fixture.Model.Requests.lock().await.is_empty());
    Fixture.Stop().await;
}

#[tokio::test]
async fn MemoryBodyLimitSupportsOriginalImportsAndRejectsOversizedEnvelopes() {
    let Fixture = Fixture::New(false).await;
    let Access = Archive(&Fixture).await;
    let Source = json!({"OperationId":"large","SourceId":"large","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"note"},"MediaType":"text/plain","Content":"x".repeat(1_100_000)});
    let mut Input = With(&Access, "Source", Source);
    assert_eq!(
        Call(&Fixture, "Sources/Import", &Input).await["Bytes"],
        1_100_000
    );
    Input["Source"]["Content"] = json!("\0".repeat(3_000_000));
    let Response = Fixture
        .Request(reqwest::Method::POST, "/Api/V3/Memory/Sources/Import")
        .json(&Input)
        .send()
        .await
        .unwrap();
    assert_eq!(Response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let Value: Value = Response.json().await.unwrap();
    assert_eq!(Value["Error"]["Code"], "Request.TooLarge");
    Fixture.Stop().await;
}

#[tokio::test]
async fn SignedFederationHasHttpLocalParityAndWithdrawsAfterSourceAclRemoval() {
    let Source = Fixture::New(false).await;
    let Target = Fixture::New(false).await;
    let SourceAccess = Archive(&Source).await;
    let TargetAccess = Archive(&Target).await;
    let Original = Call(&Source,"Sources/Import",&With(&SourceAccess,"Source",json!({"OperationId":"original","SourceId":"fact","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"observation"},"MediaType":"text/plain","Content":"Numerus 23871. 原始证据。"}))).await;
    let Left = Call(&Source, "Federation/Identity", &SourceAccess).await;
    let Right = Call(&Target, "Federation/Identity", &TargetAccess).await;
    let Now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let mut Definition = json!({"OperationId":"Receive","Kind":"Receive","Peer":Left,"SourceSpace":Original["Source"]["Space"],"DestinationSpace":{"Authority":Target.Service.Host.HostId,"SpaceId":"Project"},"Mode":"Durable","SourceIds":["fact"],"MaxBytes":4096,"ExpiresAtUnixMs":Now+3600000,"LeaseSeconds":60,"Disconnect":"Retain"});
    let Receive = Call(
        &Target,
        "Federation/Grants/Create",
        &With(&TargetAccess, "Grant", Definition.clone()),
    )
    .await;
    Definition["Kind"] = json!("Export");
    Definition["OperationId"] = json!("Export");
    Definition["Peer"] = Right;
    Definition["DestinationGrantId"] = Receive["Id"].clone();
    let Export = Call(
        &Source,
        "Federation/Grants/Create",
        &With(&SourceAccess, "Grant", Definition),
    )
    .await;
    let mut Request = With(&SourceAccess, "GrantId", Export["Id"].clone());
    Request["OperationId"] = json!("First");
    let Packet = Call(&Source, "Federation/Export", &Request).await;
    assert_eq!(
        Packet,
        Source
            .Service
            .Host
            .MemoryOperation(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Federation/Export",
                Request.clone()
            )
            .await
            .unwrap()
    );
    let Incoming = With(&TargetAccess, "Packet", Packet.clone());
    let Receipt = Call(&Target, "Federation/Receive", &Incoming).await;
    assert_eq!(
        Receipt,
        Target
            .Service
            .Host
            .MemoryOperation(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Federation/Receive",
                Incoming
            )
            .await
            .unwrap()
    );
    let Read = With(
        &TargetAccess,
        "Source",
        Receipt["Items"][0]["Source"].clone(),
    );
    assert_eq!(
        Call(&Target, "Sources/Read", &Read).await["Document"]["Content"],
        "Numerus 23871. 原始证据。"
    );
    let mut Forged = Packet;
    Forged["Payload"]["DestinationSpace"]["SpaceId"] = json!("unapproved");
    let Response = Target
        .Request(reqwest::Method::POST, "/Api/V3/Memory/Federation/Receive")
        .json(&With(&TargetAccess, "Packet", Forged))
        .send()
        .await
        .unwrap();
    assert!(!Response.status().is_success());
    let mut Latest = Source
        .Service
        .Config("MemoryArchives", "archive", 1)
        .await
        .unwrap();
    Latest["Revision"] = json!(2);
    Latest["WorkspaceIds"] = json!(["b"]);
    Source
        .Service
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "MemoryArchives",
            1,
            Latest,
        )
        .await
        .unwrap();
    Request["OperationId"] = json!("withdraw");
    let Withdrawal = Call(&Source, "Federation/Export", &Request).await;
    assert_eq!(Withdrawal["Payload"]["State"], "Revoked");
    assert_eq!(
        Call(
            &Target,
            "Federation/Receive",
            &With(&TargetAccess, "Packet", Withdrawal)
        )
        .await["State"],
        "Revoked"
    );
    assert!(
        Call(&Target, "Sources/Read", &Read)
            .await
            .get("Document")
            .is_none()
    );
    Source.Stop().await;
    Target.Stop().await;
}
