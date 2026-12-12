use super::*;

// Astra's independently resolved target identity is retained even when URL and
// model are identical. Armillary adds durable per-instance accounting and keeps
// the native transport's credential reference; URL is never an account key.
#[tokio::test]
async fn SameUrlAndModelKeepCredentialsAndSettledUsageOnTheSelectedAccount() {
    let (Dir, Store, Context, _, _) = Fixture().await;
    let (Url, Calls, Server) = Http().await;
    let mut Secrets = BTreeMap::new();
    for Id in ["a", "b"] {
        let Path = Dir.path().join(format!("key-{Id}"));
        std::fs::write(&Path, format!("fixture-key-{Id}")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        Secrets.insert(Id.to_owned(), Path);
    }
    let Drivers = Arc::new(NativeDrivers(&Store, Secrets, None));
    let mut Requirements = Requirements();
    Requirements.Profiles.clear();
    let Messages = [TextMessage("User", "account attribution")];
    for Id in ["a", "b"] {
        let mut Target = Target(Id, "local-brain");
        Target.Model.Instance.Endpoint = Url.clone();
        VllmTarget(&mut Target, &Drivers);
        Target.Model.Instance.SecretRef = Some(Id.into());
        PersistTarget(&Store, &Target, &Policy(), &Requirements).await;
        let Prepared = PreparedModel::Admit(
            Drivers.clone(),
            &Target,
            &Policy(),
            &Requirements,
            ModelInput {
                Owner: ArmillaryServerPorts::InferenceOwner::Session(&Context),
                Messages: &Messages,
                Tools: &[],
                Remaining: 20,
            },
        )
        .unwrap();
        let Measured = AdmitAttempt(
            &Store,
            &Context,
            &Prepared,
            &format!("measure-{Id}"),
            GatewayPurpose::Measure,
            None,
        )
        .await;
        let Grant = Prepared
            .Grant(
                Arc::new(Store.clone()),
                &Measured.AttemptId,
                ModelPhase::Measure,
            )
            .await
            .unwrap();
        Prepared.Measure(Grant).await.unwrap();
        let Attempt = AdmitAttempt(
            &Store,
            &Context,
            &Prepared,
            Id,
            GatewayPurpose::Generate,
            Some(20),
        )
        .await;
        let Grant = Prepared
            .Grant(
                Arc::new(Store.clone()),
                &Attempt.AttemptId,
                ModelPhase::Generate,
            )
            .await
            .unwrap();
        let Output = Prepared
            .Generate(
                Grant,
                &Events {
                    Store: Store.clone(),
                    Attempt: Attempt.AttemptId.clone(),
                },
            )
            .await
            .unwrap();
        Store
            .Journal("s", &Context.RunId)
            .CommitSampling(
                &SamplingReservation {
                    Id: Attempt.AttemptId,
                    Tokens: 20,
                },
                &Output,
            )
            .await
            .unwrap();
    }
    assert_eq!(
        *Calls.Credentials.lock().unwrap(),
        vec![
            Some("Bearer fixture-key-a".into()),
            Some("Bearer fixture-key-b".into())
        ]
    );
    assert_eq!(Calls.Chat.load(Ordering::SeqCst), 2);
    let Store = Store::Open(Dir.path()).await.unwrap();
    for Id in ["a", "b"] {
        let Query:GatewayUsageQuery=serde_json::from_value(json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":10,"InstanceId":Id,"State":"Settled"})).unwrap();
        let Page = Store.GatewayUsage(&Query).await.unwrap();
        assert_eq!(Page.Items.len(), 2);
        assert!(
            Page.Items
                .iter()
                .all(|Item| Item.Attempt.Decision.Target.Instance.Id == Id)
        );
        let Generation = Page
            .Items
            .iter()
            .find(|Item| Item.Call.CallId == Id)
            .unwrap();
        assert_eq!(
            Generation.Attempt.Usage.as_ref().unwrap().Quantities[0]
                .Quantity
                .as_deref(),
            Some("5")
        );
        assert!(
            !serde_json::to_string(&Page)
                .unwrap()
                .contains("fixture-key")
        );
    }
    Server.abort();
}
