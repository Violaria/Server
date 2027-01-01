use super::*;

struct Case {
    Catalog: ArmillaryProtocol::ScreenCatalog,
    Target: Targets::Target,
    Call: ToolCall,
    Request: PhoneDispatch,
    Limits: Control,
}
impl Case {
    fn New(Mode: &str, A: Value) -> Self {
        let Component = json!({"Driver":"Pad","Endpoint":"Test","Settings":{}});
        let mut Input = Component.clone();
        Input["Settings"] = json!({"OperationMode":Mode,"StepLimit":"1"});
        let Request=PhoneDispatch{PhoneId:"b".repeat(64),ConnectionId:Id(),Registration:Id(),Generation:Some(3),Package:"example.app".into(),Action:PhoneAction::Observe,
            BindingRevision:Some(1),Phase:"Renew".into(),Owner:"a".repeat(64),DeadlineMs:0,Operation:None,Step:None,
            Screen:Some(serde_json::from_value(json!({"TargetId":"pad","Revision":1,"Name":"Pad","BindingRevision":1,"Source":Component,"Input":Input,"Extras":[]})).unwrap())};
        let mut Target = Targets::Target::New(Id(), Some(PhonePoint { X: 500, Y: 500 }));
        let Frame = ScreenFrame {
            Number: 4,
            ObservationId: Target.Observation.clone(),
            Space: ScreenSpace::FramePixels,
            Width: 9,
            Height: 11,
        };
        Target.Frame = Some((Frame, Instant::now()));
        let Call = ToolCall {
            Id: Id(),
            Name: "ScreenStep".into(),
            Arguments: json!({"Package":Request.Package,"PhoneId":Request.PhoneId,"ObservationId":Target.Observation,"Number":4,"Action":A}),
        };
        let Offer = |Role: &str, Caps: Screen::Capabilities| json!({"Driver":"Pad","Title":"Test","Role":Role,"Endpoint":"Test","Capabilities":Caps.Describe(),"Parameters":[]});
        let Catalog=serde_json::from_value(json!({"Items":[Offer("Source",Screen::Capabilities{PositionFeedback:true,..Default::default()}),Offer("Input",Screen::Capabilities{
            Contacts:2,TouchRange:255,RelativeRange:255,KeyboardKeys:6,Buttons:5,Wheel:true,DoubleClick:true,..Default::default()
        })]})).unwrap();
        let Limits = Control::New(Policy(&Request).unwrap().unwrap(), Instant::now());
        Self {
            Catalog,
            Request,
            Call,
            Target,
            Limits,
        }
    }
    fn Advance(&mut self) {
        let (Frame, At) = self.Target.Frame.as_mut().unwrap();
        Frame.Number += 1;
        Frame.ObservationId = Id();
        *At = Instant::now();
        self.Target.Observation = Frame.ObservationId.clone();
        self.Call.Arguments["ObservationId"] = json!(Frame.ObservationId);
        self.Call.Arguments["Number"] = json!(Frame.Number);
    }
    fn Plan(&mut self) -> Result<Next> {
        Plan(
            &self.Target,
            &self.Request,
            &self.Call,
            &mut self.Limits,
            Some(&self.Catalog),
        )
    }
}
#[test]
fn StorageRequiresTheSavedTargetAndCannotBeEnabledByTheCaller() {
    let mut C = Case::New("Drive", json!({}));
    assert!(Retain(&C.Request, true).unwrap());
    for Mode in ["Session", "Transient", "Unknown"] {
        C.Request
            .Screen
            .as_mut()
            .unwrap()
            .Source
            .Settings
            .insert("FrameRetention".into(), Mode.into());
        match Mode {
            "Session" => assert!(Retain(&C.Request, true).unwrap()),
            "Transient" => {
                assert!(!Retain(&C.Request, false).unwrap());
                assert!(
                    format!("{:?}", Retain(&C.Request, true).unwrap_err())
                        .contains("FrameRetention")
                );
            }
            _ => assert!(Retain(&C.Request, false).is_err()),
        }
    }
}
fn Actions() -> Vec<Value> {
    let P = json!({"X":4,"Y":5});
    let E = json!({"X":2,"Y":3});
    vec![
        json!({"Kind":"Move","Point":P}),
        json!({"Kind":"Click","Point":P,"Button":"Left"}),
        json!({"Kind":"DoubleClick","Point":P,"Button":"Left"}),
        json!({"Kind":"Drag","Point":P,"End":E,"Button":"Left","DurationMs":320}),
        json!({"Kind":"LongPress","Point":P,"DurationMs":700}),
        json!({"Kind":"Scroll","Point":P,"Steps":2}),
        json!({"Kind":"Touch","Contacts":[{"Start":P,"End":E}],"DurationMs":210}),
        json!({"Kind":"Key","Name":"Back"}),
        json!({"Kind":"Type","Text":"sample"}),
        json!({"Kind":"Wait","DurationMs":250}),
        json!({"Kind":"Open","Application":"example.app"}),
        json!({"Kind":"Say","Text":"sample"}),
        json!({"Kind":"Done"}),
    ]
}
#[test]
fn ToolSchemaIsIndependentAndEveryActionCanBePreviewed() {
    let Schema = Specs(&BTreeMap::from([("ScreenStep".into(), "Step".into())]))
        .pop()
        .unwrap()
        .InputSchema;
    assert!(!Schema.to_string().contains("$ref"));
    assert_eq!(
        Schema["properties"]["Action"]["oneOf"]
            .as_array()
            .unwrap()
            .len(),
        Actions().len()
    );
    for Mode in ["DryRun", "Guide"] {
        for A in Actions() {
            let mut C = Case::New(Mode, A.clone());
            assert!(Class(&C.Request, &C.Call).unwrap().is_none());
            let Next::Local(Reply, Delay) = C.Plan().unwrap() else {
                panic!("unexpected dispatch")
            };
            assert_eq!(Reply["Preview"], true);
            assert_eq!(Reply["Frame"], json!({"Number":4,"Width":9,"Height":11}));
            assert_eq!(Reply["Kind"], A["Kind"]);
            assert_eq!(Reply["Applied"], false);
            assert_eq!(Reply.get("Text").is_some(), A["Kind"] == "Say");
            assert_eq!(Delay, Duration::ZERO);
            assert!(C.Plan().is_err());
            assert!(Preview(&C.Request, &C.Call).is_none());
        }
    }
}
#[test]
fn AStepCannotInventAGrantOrChangeTheApprovedPayload() {
    for Mode in ["Drive", "Background"] {
        for A in Actions() {
            let mut C = Case::New(Mode, A.clone());
            let Category = match Class(&C.Request, &C.Call) {
                Err(Fault) => {
                    assert_eq!(Fault.Code, "Phone.Denied");
                    assert!(C.Plan().is_err());
                    continue;
                }
                Ok(None) => {
                    assert!(matches!(C.Plan(), Ok(Next::Local(..))));
                    continue;
                }
                Ok(Some(Category)) => Category,
            };
            assert!(C.Plan().is_err());
            assert_eq!(
                Action(PermissionTool(&Category).unwrap()),
                Some(Category.clone())
            );
            C.Request.Action = Category;
            if C.Request.Action == PhoneAction::Launch {
                let Missing = C.Plan().err().unwrap();
                assert!(format!("{Missing:?}").contains("Applications"));
                let mut Extra = C.Catalog.Items[0].clone();
                Extra.Role = ArmillaryProtocol::ScreenRole::Extra;
                Extra.Capabilities = Screen::Capabilities {
                    Applications: true,
                    ..Default::default()
                }
                .Describe();
                C.Catalog.Items.push(Extra);
                // A discovered component has no effect until explicitly selected.
                assert!(C.Plan().is_err());
                let Config = C.Request.Screen.as_mut().unwrap();
                Config.Extras.push(Config.Source.clone());
                C.Call.Arguments["Action"]["Application"] = json!("example.other");
                assert!(C.Plan().is_err());
                C.Call.Arguments["Action"] = A.clone();
            }
            let Approved = Preview(&C.Request, &C.Call).unwrap();
            let Next::Dispatch(Translated) = C.Plan().unwrap() else {
                panic!("no dispatch")
            };
            assert_eq!(json!(Translated.Action), A);
            assert!(C.Plan().is_err());
            let Reply = ResultWithReceipt(
                &C.Call,
                Some(&Approved),
                Ok(json!({"Applied":true,"Verified":true})),
            )
            .unwrap();
            assert!(Reply.Receipt.is_some());
            C.Call.Arguments["Number"] = json!(5);
            assert!(Preview(&C.Request, &C.Call).as_ref() != Some(&Approved));
        }
    }
}
#[test]
fn OnlyLiveWaitsSampleAndChargeTheChosenDelay() {
    for Mode in ["Guide", "DryRun", "Drive", "Background"] {
        let mut C = Case::New(Mode, json!({"Kind":"Wait","DurationMs":95,"MaximumMs":150}));
        let Next::Local(Reply, Wait) = C.Plan().unwrap() else {
            panic!()
        };
        if C.Limits.Policy().Preview() {
            assert!(Wait.is_zero() && Reply.get("WaitMs").is_none());
        } else {
            assert!((95..=150).contains(&Wait.as_millis()));
            assert_eq!(Reply["WaitMs"], json!(Wait.as_millis()));
        }
    }
    for Delay in [
        json!({"DurationMs":2000,"MaximumMs":1000}),
        json!({"DurationMs":2200,"MaximumMs":2600}),
    ] {
        let mut C = Case::New("Drive", Delay);
        C.Call.Arguments["Action"]["Kind"] = json!("Wait");
        let mut Policy = C.Limits.Policy().clone();
        Policy.Time = Duration::from_secs(1);
        C.Limits = Control::New(Policy, Instant::now());
        assert!(C.Plan().is_err());
        assert_eq!(C.Limits.Progress(Instant::now())["Steps"], 0);
    }
}
#[test]
fn EveryLiveActionUsesOneBudgetAcrossObservations() {
    for Mode in ["Drive", "Background"] {
        let mut C = Case::New(Mode, json!({}));
        let Config = C.Request.Screen.as_mut().unwrap();
        Config
            .Input
            .Settings
            .insert("StepLimit".into(), "20".into());
        Config.Extras.push(Config.Source.clone());
        let mut Launcher = C.Catalog.Items[0].clone();
        Launcher.Role = ArmillaryProtocol::ScreenRole::Extra;
        Launcher.Capabilities = Screen::Capabilities {
            Applications: true,
            ..Default::default()
        }
        .Describe();
        C.Catalog.Items.push(Launcher);
        C.Limits = Control::New(Policy(&C.Request).unwrap().unwrap(), Instant::now());
        for (N, A) in Actions().into_iter().enumerate() {
            C.Advance();
            C.Call.Arguments["Action"] = A.clone();
            let Required = Class(&C.Request, &C.Call).unwrap();
            C.Request.Action = Required.clone().map_or(PhoneAction::Observe, |V| V);
            match C.Plan().unwrap() {
                Next::Dispatch(S) => {
                    assert!(Required.is_some());
                    assert_eq!(json!(S.Action), A);
                    assert_eq!(S.Frame.Number, N as u64 + 5);
                }
                Next::Local(Reply, Wait) => {
                    assert!(Required.is_none());
                    assert_eq!(Reply["Applied"], false);
                    assert_eq!(
                        Wait,
                        if A["Kind"] == "Wait" {
                            Duration::from_millis(250)
                        } else {
                            Duration::ZERO
                        }
                    );
                }
            }
            assert_eq!(C.Limits.Progress(Instant::now())["Steps"], N + 1);
        }
        assert!(format!("{:?}", C.Plan().err().unwrap()).contains("LoopBudget"));
    }
}
#[test]
fn RejectStaleWrongCoordinatesAndUnsupportedActions() {
    let A = json!({"Kind":"Click","Button":"Left","Point":{"X":4,"Y":5}});
    let mut C = Case::New("Drive", A.clone());
    C.Request.Action = PhoneAction::Tap;
    C.Call.Arguments["Action"]["Point"]["X"] = json!(3);
    assert!(C.Plan().is_err());
    let mut C = Case::New("Guide", A.clone());
    C.Call.Arguments["Action"]["Point"]["X"] = json!(9);
    assert!(C.Plan().is_err());
    C.Call.Arguments["Action"] = A;
    let mut Lease = Targets::Lease {
        Device: Id(),
        Request: C.Request.clone(),
        Target: Some(C.Target),
    };
    C.Call.Arguments["Number"] = json!(5);
    assert!(Lease.Consume(&mut C.Call, &C.Request).is_err());
    C.Call.Arguments["Number"] = json!(4);
    assert!(Lease.Consume(&mut C.Call, &C.Request).is_err());
    // An otherwise valid, numbered frame must still expire.
    let mut C = Case::New("Guide", C.Call.Arguments["Action"].clone());
    C.Target.Frame.as_mut().unwrap().1 =
        Instant::now() - Duration::from_secs(LimitPhoneLeaseSeconds);
    Lease.Target = Some(C.Target);
    assert!(Lease.Consume(&mut C.Call, &C.Request).is_err());
}
#[test]
fn PreviewAndDispatchTimeTheVerifiedFrameWithOrWithoutLoopCounters() {
    let mut C = Case::New("Guide", json!({"Kind":"Wait","DurationMs":80}));
    let Start = Instant::now();
    let (Frame, At) = C.Target.Frame.as_mut().unwrap();
    Frame.Number = 17;
    *At = Start - Duration::from_millis(482);
    for Limits in [Some(&C.Limits), None] {
        let V = Summary(&C.Target, Limits, Start).unwrap();
        assert_eq!(V["Number"], 17);
        assert_eq!(V["FrameToCallMs"], 482);
        assert_eq!(V.get("Loop").is_some(), Limits.is_some());
    }
    C.Target.Frame = None;
    assert!(Summary(&C.Target, None, Start).is_none());
}
#[test]
fn SelectedComponentsDecideThePlan() {
    for (A, Name, Missing) in [
        (
            json!({"Kind":"Scroll","Point":{"X":4,"Y":5},"Steps":1}),
            "PhoneSwipe",
            "Wheel",
        ),
        (json!({"Kind":"Key","Code":24}), "PhoneKey", "Keyboard"),
        (
            json!({"Kind":"Touch","DurationMs":230,"Contacts":[{"Start":{"X":4,"Y":5}},{"Start":{"X":2,"Y":3}}]}),
            "PhoneTap",
            "Touch",
        ),
    ] {
        let mut C = Case::New("Drive", A);
        C.Target.ModelCoordinates = true;
        C.Request.Action = Action(Name).unwrap();
        let Offers = C.Catalog.clone();
        C.Catalog.Items[1].Capabilities.clear();
        let Error = C.Plan().err().unwrap();
        assert!(format!("{Error:?}").contains(Missing));
        C.Catalog = Offers;
        assert!(matches!(C.Plan(), Ok(Next::Dispatch(_))));
    }
}
#[test]
fn NoStationaryContactMayLeaveTheLocatedTarget() {
    let Hit = json!({"X":4,"Y":5});
    let Other = json!({"X":2,"Y":3});
    for (Contacts, Located) in [
        (json!([{"Start":Hit}]), true),
        (json!([{"Start":Hit},{"Start":Other}]), false),
        (json!([{"Start":Other},{"Start":Hit}]), false),
        (json!([{"Start":Hit,"End":Other},{"Start":Other}]), false),
        // Two moving fingers are a swipe and never activate a control.
        (
            json!([{"Start":Hit,"End":Other},{"Start":Other,"End":Hit}]),
            true,
        ),
    ] {
        let A = json!({"Kind":"Touch","DurationMs":230,"Contacts":Contacts});
        for Free in [false, true] {
            let mut C = Case::New("Drive", A.clone());
            C.Target.ModelCoordinates = Free;
            C.Request.Action = Class(&C.Request, &C.Call).unwrap().unwrap();
            match C.Plan() {
                Ok(Next::Dispatch(_)) => assert!(Free || Located, "{Contacts}"),
                Ok(Next::Local(..)) => panic!("unexpected preview"),
                Err(E) => {
                    assert!(!Free && !Located, "{Contacts}");
                    assert_eq!(E.Code, "Phone.Stale");
                    assert_eq!(C.Limits.Progress(Instant::now())["Steps"], 0);
                }
            }
        }
    }
}
#[test]
fn ReconnectOrLegacyToolCannotResetLimits() {
    let mut C = Case::New("Drive", json!({"Kind":"Done"}));
    let StartAt = Instant::now();
    let mut Limits = None;
    Start(&mut Limits, &C.Request, StartAt).unwrap();
    C.Request.Action = PhoneAction::Tap;
    Legacy(&mut Limits, &C.Request, &C.Call).unwrap();
    C.Request.ConnectionId = Id();
    assert!(Start(&mut Limits, &C.Request, StartAt).is_err());
    C.Request.Screen.as_mut().unwrap().Revision += 1;
    assert_eq!(
        Start(&mut Limits, &C.Request, StartAt).unwrap_err().Code,
        "Phone.Denied"
    );
    C.Request.Screen = None;
    assert!(Start(&mut Limits, &C.Request, StartAt).is_err());
}

#[test]
fn PlanFromAnIndependentCatalog() {
    use std::io::Write;
    let Catalog: ArmillaryProtocol::ScreenCatalog = match std::env::var("ARMILLARY_TEST_CATALOG") {
        Ok(Text) => serde_json::from_str(&Text).unwrap(),
        Err(std::env::VarError::NotPresent) => {
            let mut Sample = Case::New("Drive", json!({})).Catalog;
            Sample.Items[1].Capabilities = Screen::Capabilities {
                KeyboardKeys: 4,
                DoubleClick: true,
                RelativeRange: 127,
                Wheel: true,
                Buttons: 3,
                ..Default::default()
            }
            .Describe();
            Sample
        }
        Err(E) => panic!("{E}"),
    };
    Screen::ValidateCatalog(&Catalog).unwrap();
    let Point = json!({"X":4,"Y":5});
    let mut Wire = vec![];
    let mut C = Case::New("Drive", json!({}));
    let Config = C.Request.Screen.as_mut().unwrap();
    Config.TargetId = C.Request.PhoneId.clone();
    Config.Input.Settings.insert("StepLimit".into(), "9".into());
    for (Part, Role) in [
        (&mut Config.Source, ArmillaryProtocol::ScreenRole::Source),
        (&mut Config.Input, ArmillaryProtocol::ScreenRole::Input),
    ] {
        let Offering = Catalog.Items.iter().find(|I| I.Role == Role).unwrap();
        Part.Driver = Offering.Driver.clone();
        Part.Endpoint = Offering.Endpoint.clone();
    }
    C.Limits = Control::New(Policy(&C.Request).unwrap().unwrap(), Instant::now());
    C.Catalog = Catalog;
    for A in [
        json!({"Kind":"Touch","Contacts":[{"Start":Point}],"DurationMs":90}),
        json!({"Kind":"Move","Point":Point}),
        json!({"Kind":"Key","Name":"Ctrl+A"}),
        json!({"Kind":"Key","Code":47}),
        json!({"Kind":"Scroll","Point":Point,"Steps":-2}),
        json!({"Kind":"Click","Point":Point,"Button":"Right"}),
        json!({"Kind":"DoubleClick","Point":Point,"Button":"Left"}),
        json!({"Kind":"LongPress","Point":Point,"DurationMs":700}),
        json!({"Kind":"Type","Text":"Az"}),
        json!({"Kind":"Drag","Point":Point,"End":{"X":2,"Y":3},"Button":"Left","DurationMs":160}),
    ] {
        C.Call.Arguments["Action"] = A.clone();
        C.Request.Action = Class(&C.Request, &C.Call).unwrap().unwrap();
        C.Advance();
        if A["Kind"] == "Touch" {
            let E = C.Plan().err().unwrap();
            assert_eq!(E.Code, "Phone.Denied");
            assert!(format!("{E:?}").contains("Touch"));
            continue;
        }
        let Next::Dispatch(Step) = C.Plan().unwrap() else {
            panic!("expected dispatch")
        };
        assert_eq!(json!(Step.Action), A);
        C.Request.Step = Some(*Step);
        C.Request.Phase = "Execute".into();
        C.Request.DeadlineMs = 1;
        ValidateDocument("PhoneDispatch", &json!(C.Request)).unwrap();
        Wire.push(C.Request.clone());
    }
    C.Advance();
    assert!(format!("{:?}", C.Plan().err().unwrap()).contains("LoopBudget"));
    let mut Output = std::io::stdout();
    writeln!(Output, "ScreenDispatch {}", json!(Wire)).unwrap();
}
