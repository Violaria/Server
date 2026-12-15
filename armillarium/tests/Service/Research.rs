use super::*;

#[tokio::test]
async fn SelectedResearchCollectionRequiresAuthProtocolCsrfAndRealEvidence() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    Fixture.Service.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "MemoryArchives",0,json!({"Id":"archive","Revision":1,"Identity":{"Authority":Fixture.Service.Host.HostId,"SpaceId":"web"},"Scope":{"Kind":"Project","Key":"a"},"WorkspaceIds":["a"],"MaxSourceBytes":4096,"MaxTotalBytes":65536,"MaxVersions":10})).await.unwrap();
    let Input = json!({"OperationId":"collect-once","SessionId":Session.Id,"EvidenceArtifactId":"not-a-page","Archive":{"Id":"archive","Revision":1}});
    let Url = format!("{}/Api/V3/Research/Collect", Fixture.Url);
    assert_eq!(
        Fixture
            .Client
            .post(&Url)
            .json(&Input)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        Fixture
            .Client
            .post(&Url)
            .bearer_auth(&Fixture.Token)
            .json(&Input)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_IMPLEMENTED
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
            .json(&Input)
    };
    assert_eq!(
        Request().send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let Denied = Request()
        .header("X-CSRF-Token", Login["CsrfToken"].as_str().unwrap())
        .send()
        .await
        .unwrap();
    assert!(!Denied.status().is_success());
    assert_eq!(
        Denied.json::<Value>().await.unwrap()["Error"]["Code"],
        "Research.EvidenceMissing"
    );
    let Direct = Fixture
        .Service
        .Host
        .CollectResearchPage(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(Input.clone()).unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(Direct.Code, "Research.EvidenceMissing");
    let mut Malformed = Input;
    Malformed["RawHtml"] = json!("forged");
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, "/Api/V3/Research/Collect")
            .json(&Malformed)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert!(
        Fixture
            .Service
            .Host
            .Meta()
            .Features
            .contains(&"ResearchCollection".into())
    );
    Fixture.Stop().await;
}
