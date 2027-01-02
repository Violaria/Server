use super::*;

fn Target() -> ScreenAssignment {
    let Part = json!({"Driver":"Desk","Endpoint":"one","Settings":{}});
    serde_json::from_value(json!({"DeviceId":"desk","NodeId":"node","Configuration":{
        "TargetId":"screen-desk","BindingRevision":1,"Revision":2,"Name":"Desk",
        "Source":Part,"Input":Part,"Extras":[]}}))
    .unwrap()
}
fn Input(Settings: Value) -> ScreenInput {
    serde_json::from_value(json!({"DeviceId":"desk","NodeId":"node","Revision":5,
        "Input":{"Driver":"Desk","Endpoint":"one","Settings":Settings}}))
    .unwrap()
}
fn Look(State: &mut Use, Registration: &str) -> String {
    let Id = Id();
    let Frame =
        json!({"ObservationId":Id,"Number":1,"Space":"FramePixels","Width":400,"Height":200});
    State.Seen.insert(
        "screen-desk".into(),
        Seen {
            Frame: serde_json::from_value(Frame).unwrap(),
            Picture: json!({"Id":"kept"}),
            Target: Target(),
            Registration: Registration.into(),
            At: Instant::now(),
        },
    );
    Id
}
fn Click(X: u64) -> Value {
    json!({"Kind":"Click","Point":{"X":X,"Y":9},"Button":"Left"})
}

#[test]
fn ASchemaStandsOnItsOwnAndOnlyOperatingHasAnEffect() {
    for Spec in Specs() {
        assert!(
            !Spec.InputSchema.to_string().contains("$ref"),
            "{}",
            Spec.Name
        );
        jsonschema::validator_for(&Spec.InputSchema).unwrap();
        let Writes = Spec.SideEffect == SideEffect::Reconcile;
        assert_eq!(
            Writes,
            matches!(Spec.Name.as_str(), "ScreenOperate" | "ScreenDelete")
        );
        // Deleting something is always for a person to approve.
        assert_eq!(
            Spec.Attributes.Approval.Kind == ArmillaryProtocol::ToolApprovalKind::Always,
            Spec.Name == "ScreenDelete"
        );
    }
}
#[test]
fn TextBeyondAsciiIsPointedToTheInputMethod() {
    let Told = |Cause: &str| {
        Refused(
            &serde_json::from_value(json!({
                "Code":"Phone.Offline","Message":format!("Screen unavailable: {Cause}")
            }))
            .unwrap(),
        )
    };
    let Text = Told("InputMethod");
    assert_eq!(Text.Code, "Phone.Invalid");
    assert!(Text.Message.contains("pinyin"));
    // The step may be tried again from a new picture.
    let Unseen = Told("PositionFeedback");
    assert_eq!(Unseen.Code, "Phone.Stale");
    assert!(Unseen.Message.contains("nothing was pressed"));
    assert_eq!(Told("Wheel").Code, "Phone.Offline");
    let Unnamed = Told("Keyboard");
    assert_eq!(Unnamed.Code, "Phone.Invalid");
    assert!(Unnamed.Message.contains("Nothing was sent"));
    let Guarded = Told("Protected");
    assert_eq!(Guarded.Code, "Phone.Protected");
    assert!(Guarded.Message.contains("a person has to act"));
}
#[test]
fn TheSameKeysAgainAndAgainAreCalledOut() {
    let mut State = Use::default();
    let Escape = json!({"Kind":"Key","Name":"Escape"});
    let mut Send = |Screen: &str, Action: &Value| State.Repeat(Screen, Action).is_some();
    assert!(!Send("one", &Escape) && !Send("one", &Escape));
    assert!(Send("one", &Escape) && Send("one", &Escape));
    // Another key, another screen or the mouse starts over.
    assert!(!Send("two", &Escape));
    assert!(!Send("two", &json!({"Kind":"Key","Name":"Tab"})));
    assert!(!Send("two", &Escape) && !Send("two", &Escape));
    assert!(!Send("two", &Click(3)));
    assert!(!Send("two", &Escape));
}
#[test]
fn AnObservationServesOneStepOnTheSameScreen() {
    let Registration = Id();
    let mut State = Use::default();
    let Current = Look(&mut State, &Registration);
    let Named = |Id: &str| json!({"ObservationId":Id});
    // An old reference leaves the latest observation alone.
    assert!(
        State
            .Spend(&Named(&Id()), &Target(), &Registration)
            .is_err()
    );
    assert!(
        State
            .Spend(&Named(&Current), &Target(), &Registration)
            .is_ok()
    );
    assert!(
        State
            .Spend(&Named(&Current), &Target(), &Registration)
            .is_err()
    );

    let Restarted = Look(&mut State, &Registration);
    assert!(State.Spend(&Named(&Restarted), &Target(), &Id()).is_err());
    let Renamed = Look(&mut State, &Registration);
    let mut Other = Target();
    Other.Configuration.Revision += 1;
    assert!(
        State
            .Spend(&Named(&Renamed), &Other, &Registration)
            .is_err()
    );
}
#[test]
fn StepsAreCountedAcrossScreensAndPreviewsStayOnTheHost() {
    let Registration = Id();
    let mut State = Use::default();
    let Id = Look(&mut State, &Registration);
    let Arguments = json!({"ObservationId":Id});
    let Seen = State.Spend(&Arguments, &Target(), &Registration).unwrap();

    let Two = Input(json!({"StepLimit":"2"}));
    let Outside = State.Plan(&Two, &Seen, &Click(400)).unwrap_err();
    assert_eq!(Outside.Code, "Phone.Invalid");
    let Next::There(Step) = State.Plan(&Two, &Seen, &Click(399)).unwrap() else {
        panic!("a click goes to the computer")
    };
    assert_eq!((Step.Generation, &Step.ConnectionId), (5, &Registration));
    let Wait = json!({"Kind":"Wait","DurationMs":80});
    let Next::Here(Reply, Time) = State.Plan(&Two, &Seen, &Wait).unwrap() else {
        panic!("waiting needs no input")
    };
    assert_eq!(
        (Time, &Reply["Delivered"]),
        (Duration::from_millis(80), &json!(false))
    );
    assert_eq!(
        State.Plan(&Two, &Seen, &Click(1)).unwrap_err().Code,
        "Phone.Denied"
    );

    let mut State = Use::default();
    let Guide = Input(json!({"OperationMode":"Guide","GuideColor":"Blue"}));
    let Next::Here(Reply, _) = State.Plan(&Guide, &Seen, &Click(1)).unwrap() else {
        panic!("a preview is not sent")
    };
    assert_eq!(Reply["Preview"], true);
    // What a mark on the picture needs.
    assert_eq!(
        (
            &Reply["Mode"],
            &Reply["GuideColor"],
            &Reply["Picture"]["Id"]
        ),
        (&json!("Guide"), &json!("Blue"), &json!("kept"))
    );
    assert_eq!(Reply["Frame"], json!({"Number":1,"Width":400,"Height":200}));
    let Done = json!({"Kind":"Done"});
    assert!(matches!(
        State.Plan(&Guide, &Seen, &Done),
        Ok(Next::Here(..))
    ));
    assert!(State.Plan(&Guide, &Seen, &Click(1)).is_err());
}
#[tokio::test]
async fn OneRunHasTheComputerUntilItEnds() {
    let Manager = Manager::New(None);
    let Run = |Name: &str| ("session".to_owned(), Name.to_owned());
    Manager.Hold("desk", &Run("first")).await.unwrap();
    Manager.Hold("desk", &Run("first")).await.unwrap();
    Manager.Hold("other", &Run("second")).await.unwrap();
    let Refused = Manager.Hold("desk", &Run("second")).await.unwrap_err();
    assert_eq!(Refused.Code, "Phone.Busy");
    Manager.End("session", "first").await;
    Manager.Hold("desk", &Run("second")).await.unwrap();
}
#[test]
fn OnlyTheKindOfFailureLeavesTheNode() {
    let Read = |Code: &str, Message: &str| {
        Refused(&ArmillaryProtocol::DeviceFault {
            Code: Code.into(),
            Message: Message.into(),
            Unknown: None,
        })
    };
    assert_eq!(Read("Phone.Stale", "x").Code, "Phone.Stale");
    assert_eq!(Read("Phone.Protected", "x").Code, "Phone.Protected");
    let Named = Read("Phone.Offline", "Screen unavailable: Calibration");
    assert!(Named.Message.ends_with("Calibration"));
    let Hidden = Read("Phone.Offline", "Screen unavailable: /dev/serial");
    assert!(!Hidden.Message.contains("serial"));
}
