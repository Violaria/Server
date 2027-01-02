//! Device control through the Host: the devices and abilities a Recipe
//! grants its Sessions, and shells on devices as Jobs of a Session and for
//! operators. The devices are played by the tests.
#[path = "Support/DeviceFixture.rs"]
mod DeviceFixture;
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
#[path = "DeviceControl/Screens.rs"]
mod Screens;
#[path = "DeviceControl/Selection.rs"]
mod Selection;
use ArmillaryProtocol::*;
use DeviceFixture::*;
use serde_json::{Value, json};

/// The devices `ListDevices` shows a Session of `recipe`, by name, with the
/// abilities granted on each.
async fn Listed(Fixture: &Fixture, Recipe: &str) -> Vec<(String, Value)> {
    let Session = Fixture.Session(Recipe).await;
    let Run = Fixture.Ask(&Session, "ListDevices", json!({})).await;
    let Result = Fixture.Result(&Session, &Run, "ListDevices").await;
    assert_eq!(Result["IsError"], false, "{Result}");
    Result["Content"]["Devices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|Device| {
            (
                Device["Name"].as_str().unwrap().to_owned(),
                Device["Granted"].clone(),
            )
        })
        .collect()
}

/// The device a prepared remote command or shell is to run on.
fn Chosen(Approval: &Value) -> String {
    Approval["Preview"]["Job"]["Prepared"]["Device"]["Name"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn ARecipeSeesAndUsesOnlyTheDevicesItGrants() {
    let Fixture = Fixture::New(8).await;
    let Workstation = Fixture.Join("workstation", &["infer"], None, true).await;
    let Prism = Fixture.Join("prism", &["infer"], None, true).await;
    Fixture
        .Host
        .Identity
        .OwnDevice(&Owner, &Workstation.Id)
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .Identity
            .OwnDevice(&Owner, "absent")
            .await
            .unwrap_err()
            .Code,
        "Device.NotFound"
    );
    let Workstation = Fixture.Allow(&Workstation, &["infer"]).await;
    let Prism = Fixture.Allow(&Prism, &["infer"]).await;
    let WorkstationLine = Fixture.Connect(&Workstation).await;
    let _PrismLine = Fixture.Connect(&Prism).await;
    Fixture
        .Recipe(
            "PrismCommands",
            Some(json!([{"Device":Prism.Id,"Abilities":["Commands"]}])),
        )
        .await;

    assert_eq!(
        Listed(&Fixture, "PrismCommands").await,
        [("prism".to_owned(), json!(["Commands"]))]
    );
    let Session = Fixture.Session("PrismCommands").await;
    // A device the Recipe does not grant is refused by name.
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":{"Program":"infer","Arguments":[],"Device":"workstation"}}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NotGranted", "{Refused}");
    assert_eq!(Refused["Params"]["Device"], "#1 workstation");
    assert_eq!(Refused["Params"]["Ability"], "Commands");
    // Choosing by needs looks only at granted devices: without the grant the
    // lower number, workstation, would win.
    let (Run, Approval) = Fixture
        .Prepared(
            &Session,
            "RemoteCommand",
            json!({"Program":"infer","Arguments":[],"Needs":{}}),
        )
        .await;
    assert_eq!(Chosen(&Approval), "prism");
    Fixture.Deny(&Session, &Run, &Approval).await;
    // Transfers need the ability at both ends; shells their own.
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"Transfer","Input":{"From":{"Device":"prism","Path":"/data/a"},"To":{"Device":"prism","Path":"/data/b"}}}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NotGranted", "{Refused}");
    assert_eq!(Refused["Params"]["Ability"], "Transfer");
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"Shell","Input":{"Device":"prism"}}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NotGranted", "{Refused}");
    assert_eq!(Refused["Params"]["Device"], "#2 prism");
    assert_eq!(Refused["Params"]["Ability"], "Shell");
    // No device was asked for anything it was not granted.
    assert!(WorkstationLine.State.Calls.lock().unwrap().is_empty());
    Fixture.Stop().await;
}

#[tokio::test]
async fn ARecipeWithoutGrantsUsesEveryDeviceAndAbility() {
    let Fixture = Fixture::New(8).await;
    let Workstation = Fixture.Join("workstation", &["infer"], None, true).await;
    let Prism = Fixture.Join("prism", &["infer"], None, true).await;
    let Workstation = Fixture.Allow(&Workstation, &["infer"]).await;
    let Prism = Fixture.Allow(&Prism, &["infer"]).await;
    let _WorkstationLine = Fixture.Connect(&Workstation).await;
    let _PrismLine = Fixture.Connect(&Prism).await;
    Fixture.Recipe("Open", None).await;

    let Every = json!(["Commands", "Transfer", "Shell"]);
    assert_eq!(
        Listed(&Fixture, "Open").await,
        [
            ("workstation".to_owned(), Every.clone()),
            ("prism".to_owned(), Every.clone())
        ]
    );
    let Session = Fixture.Session("Open").await;
    let (Run, Approval) = Fixture
        .Prepared(
            &Session,
            "RemoteCommand",
            json!({"Program":"infer","Arguments":[],"Needs":{}}),
        )
        .await;
    assert_eq!(Chosen(&Approval), "workstation");
    Fixture.Deny(&Session, &Run, &Approval).await;
    let (Run, Approval) = Fixture
        .Prepared(
            &Session,
            "RemoteCommand",
            json!({"Program":"infer","Arguments":[],"Device":"#2"}),
        )
        .await;
    assert_eq!(Chosen(&Approval), "prism");
    Fixture.Deny(&Session, &Run, &Approval).await;
    Fixture.Stop().await;
}

#[tokio::test]
async fn GrantsCombineAndAnEmptyListSeesNoDevice() {
    let Fixture = Fixture::New(8).await;
    let Workstation = Fixture.Join("workstation", &["infer"], None, true).await;
    let Prism = Fixture.Join("prism", &["infer"], None, true).await;
    let Workstation = Fixture.Allow(&Workstation, &["infer"]).await;
    let Prism = Fixture.Allow(&Prism, &["infer"]).await;
    let _WorkstationLine = Fixture.Connect(&Workstation).await;
    let _PrismLine = Fixture.Connect(&Prism).await;
    Fixture.Recipe("Nothing", Some(json!([]))).await;
    // `*` and a device combine; a removed device matches nothing.
    Fixture
        .Recipe(
            "Combined",
            Some(json!([
                {"Device":"*","Abilities":["Commands"]},
                {"Device":Prism.Id,"Abilities":["Shell"]},
                {"Device":"0b4c0d5e-removed","Abilities":["Transfer"]},
                {"Device":Workstation.Id,"Abilities":[]},
            ])),
        )
        .await;

    assert!(Listed(&Fixture, "Nothing").await.is_empty());
    let Session = Fixture.Session("Nothing").await;
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":{"Program":"infer","Arguments":[],"Needs":{}}}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NoneAvailable", "{Refused}");
    assert_eq!(
        Refused["Params"]["Reasons"],
        json!(["#1 workstation: NotGranted", "#2 prism: NotGranted"])
    );

    assert_eq!(
        Listed(&Fixture, "Combined").await,
        [
            ("workstation".to_owned(), json!(["Commands"])),
            ("prism".to_owned(), json!(["Commands", "Shell"]))
        ]
    );
    let Session = Fixture.Session("Combined").await;
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"Shell","Input":{"Device":"workstation"}}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NotGranted", "{Refused}");
    assert_eq!(Refused["Params"]["Ability"], "Shell");
    Fixture.Stop().await;
}

#[tokio::test]
async fn AShellIsRefusedWhereItIsNotAllowed() {
    let Fixture = Fixture::New(8).await;
    let Closed = Fixture.Join("closed", &[], None, false).await;
    let Away = Fixture.Join("away", &[], None, true).await;
    let Open = Fixture.Join("open", &[], None, true).await;
    let ClosedLine = Fixture.Connect(&Closed).await;
    let _OpenLine = Fixture.Connect(&Open).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;

    for (Device, Expected) in [
        ("closed", "Shell.Disabled"),
        ("away", "Workspace.Offline"),
        ("*", "Device.NotFound"),
        ("#9", "Device.NotFound"),
    ] {
        let Refused = Fixture
            .Refused(
                &Session,
                "StartJob",
                json!({"Kind":"Shell","Input":{"Device":Device}}),
            )
            .await;
        assert_eq!(Code(&Refused), Expected, "{Device}: {Refused}");
    }
    assert!(ClosedLine.State.Calls.lock().unwrap().is_empty());
    // An operator is held to the device's switch as well.
    let Start = DeviceShellStart {
        Program: None,
        Cwd: None,
        Size: PtySize {
            Rows: 24,
            Columns: 80,
        },
    };
    let Refused = Fixture
        .Host
        .OpenShell(&Owner, &Closed.Id, &Start)
        .await
        .unwrap_err();
    assert_eq!(Refused.Code, "Shell.Disabled");
    let _ = (Away, Open);
    Fixture.Stop().await;
}

#[tokio::test]
async fn AGrantedShellIsPreparedForApprovalWithItsDevice() {
    let Fixture = Fixture::New(8).await;
    let Workstation = Fixture.Join("workstation", &[], None, true).await;
    let Prism = Fixture.Join("prism", &[], None, true).await;
    let WorkstationLine = Fixture.Connect(&Workstation).await;
    let _PrismLine = Fixture.Connect(&Prism).await;
    Fixture.Recipe("Open", None).await;
    Fixture
        .Recipe(
            "PrismShell",
            Some(json!([{"Device":Prism.Id,"Abilities":["Shell"]}])),
        )
        .await;

    // Without grants every device opens shells; the approval card shows
    // where the shell runs and that it is not isolated.
    let Session = Fixture.Session("Open").await;
    let (Run, Approval) = Fixture
        .Prepared(
            &Session,
            "Shell",
            json!({"Device":"#1","Cwd":"/srv","Size":{"Rows":30,"Columns":100}}),
        )
        .await;
    let Prepared = &Approval["Preview"]["Job"]["Prepared"];
    assert_eq!(Prepared["Device"]["Id"], Workstation.Id);
    assert_eq!(Prepared["Program"], "/bin/bash");
    assert_eq!(Prepared["Cwd"], "/srv");
    assert_eq!(Prepared["Size"], json!({"Rows":30,"Columns":100}));
    assert_eq!(Prepared["Isolation"], "None");
    // Preparing asks the device nothing; the shell opens once approved.
    assert!(WorkstationLine.State.Calls.lock().unwrap().is_empty());
    Fixture.Deny(&Session, &Run, &Approval).await;
    // A granted device opens one.
    let Session = Fixture.Session("PrismShell").await;
    let (_, Approval) = Fixture
        .Prepared(&Session, "Shell", json!({"Device":"prism"}))
        .await;
    assert_eq!(Chosen(&Approval), "prism");
    Fixture.Stop().await;
}

#[tokio::test]
async fn ShellPermissionRulesApplyToTheDevicesTheyName() {
    let Fixture = Fixture::New(8).await;
    let Prism = Fixture.Join("prism", &[], None, true).await;
    let Workstation = Fixture.Join("workstation", &[], None, true).await;
    let _PrismLine = Fixture.Connect(&Prism).await;
    let _WorkstationLine = Fixture.Connect(&Workstation).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;
    Fixture
        .Host
        .AddPermissionRule(
            &Owner,
            &PermissionRuleCreate {
                Rule: serde_json::from_value(json!({"Tool":"Shell","Device":"workstation"}))
                    .unwrap(),
                WorkspaceId: "work".into(),
                SessionId: None,
            },
        )
        .await
        .unwrap();

    // A shell on workstation is approved by its rule; on prism it is asked.
    let (Run, Approval) = Fixture
        .Prepared(&Session, "Shell", json!({"Device":"workstation"}))
        .await;
    assert_eq!(Approval["Status"], "Approved", "{Approval}");
    assert_eq!(Approval["Decider"]["Kind"], "PermissionRule");
    Fixture.Result(&Session, &Run, "StartJob").await;
    let (Run, Approval) = Fixture
        .Prepared(&Session, "Shell", json!({"Device":"prism"}))
        .await;
    assert_eq!(Approval["Status"], "Pending", "{Approval}");
    assert_eq!(Approval["SuggestedRules"][0]["Tool"], "Shell", "{Approval}");
    assert_eq!(Approval["SuggestedRules"][0]["Device"], "#1", "{Approval}");
    Fixture.Deny(&Session, &Run, &Approval).await;
    Fixture.Stop().await;
}

#[tokio::test]
async fn ASessionRunsShellsSideBySideUpToItsLimit() {
    let Fixture = Fixture::New(2).await;
    let Prism = Fixture.Join("prism", &[], None, true).await;
    let Line = Fixture.Connect(&Prism).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;

    let Service = Fixture
        .Started(&Session, "Shell", json!({"Device":"prism"}))
        .await;
    let Logs = Fixture
        .Started(
            &Session,
            "Shell",
            json!({"Device":"prism","Cwd":"/var/log"}),
        )
        .await;
    for Id in [&Service, &Logs] {
        Fixture
            .Job(
                &Session,
                Id,
                |Job| Job.Summary.State == JobState::Running,
                10,
            )
            .await;
    }
    // Each Job opened its own shell, named by the Job.
    let Opened: Vec<String> = Line
        .State
        .Operations("Open")
        .into_iter()
        .map(|(Shell, _)| Shell)
        .collect();
    assert_eq!(Opened, [Service.clone(), Logs.clone()]);
    assert_eq!(Line.State.Operations("Open")[1].1["Cwd"], "/var/log");

    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"Shell","Input":{"Device":"prism"}}),
        )
        .await;
    assert_eq!(Code(&Refused), "Shell.Limit", "{Refused}");
    assert_eq!(Refused["Params"]["Limit"], 2);
    // The limit is the Session's: another Session opens its own.
    let Other = Fixture.Session("Open").await;
    Fixture
        .Started(&Other, "Shell", json!({"Device":"prism"}))
        .await;

    // Inputs reach the shell of their Job.
    let Input = |Sequence: &str, Text: &str| JobInteractionRequest {
        Sequence: Sequence.into(),
        Operation: json!({"Kind":"Input","Data":Encode(Text)}),
    };
    Fixture
        .Host
        .InteractJob(&Owner, &Session, &Service, &Input("1", "serve\n"))
        .await
        .unwrap();
    Fixture
        .Host
        .InteractJob(&Owner, &Session, &Logs, &Input("1", "tail -f app.log\n"))
        .await
        .unwrap();
    let Inputs = Line.State.Operations("Input");
    assert_eq!(Inputs[0].0, Service);
    assert_eq!(Decode(Inputs[0].1["Data"].as_str().unwrap()), "serve\n");
    assert_eq!(Inputs[1].0, Logs);
    assert_eq!(
        Decode(Inputs[1].1["Data"].as_str().unwrap()),
        "tail -f app.log\n"
    );
    assert!(
        Fixture
            .Host
            .ObserveJob(&Owner, &Session, &Logs, 0)
            .await
            .unwrap()
            .Text
            .contains("tail -f app.log")
    );
    assert!(
        !Fixture
            .Host
            .ObserveJob(&Owner, &Session, &Service, 0)
            .await
            .unwrap()
            .Text
            .contains("tail")
    );

    // A shell that ended frees its place.
    Fixture
        .Host
        .InteractJob(&Owner, &Session, &Service, &Input("2", "exit\n"))
        .await
        .unwrap();
    let Ended = Fixture.Finished(&Session, &Service, 20).await;
    assert_eq!(Ended.Summary.State, JobState::Completed, "{Ended:?}");
    let Outcome = Ended.Outcome.unwrap();
    assert!(!Outcome.IsError);
    assert_eq!(Outcome.Content["State"], "Exited");
    assert_eq!(Outcome.Content["ExitCode"], 0);
    assert!(Outcome.Content["Text"].as_str().unwrap().contains("serve"));
    Fixture
        .Started(&Session, "Shell", json!({"Device":"prism"}))
        .await;
    Fixture.Stop().await;
}

#[tokio::test]
async fn TheSessionAndAnOperatorShareAShellAndEachInputAppliesOnce() {
    let Fixture = Fixture::New(8).await;
    let Prism = Fixture.Join("prism", &[], None, true).await;
    let Line = Fixture.Connect(&Prism).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;
    let Shell = Fixture
        .Started(&Session, "Shell", json!({"Device":"prism"}))
        .await;
    Fixture
        .Job(
            &Session,
            &Shell,
            |Job| Job.Summary.State == JobState::Running,
            10,
        )
        .await;

    // The Session observes text without the terminal's control sequences.
    let Observed = Fixture
        .Host
        .ObserveJob(&Owner, &Session, &Shell, 0)
        .await
        .unwrap();
    assert!(Observed.Text.contains("ready\n$ "), "{:?}", Observed.Text);
    assert!(!Observed.Text.contains('\u{1b}'));
    assert_eq!(Observed.Value["Id"], Shell);

    // The Session's input carries the key of its interaction; a repeat of
    // the interaction applies nothing more.
    let First = JobInteractionRequest {
        Sequence: "1".into(),
        Operation: json!({"Kind":"Input","Data":Encode("make\n")}),
    };
    let Receipt = Fixture
        .Host
        .InteractJob(&Owner, &Session, &Shell, &First)
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .InteractJob(&Owner, &Session, &Shell, &First)
            .await
            .unwrap(),
        Receipt
    );
    assert_eq!(Line.State.Applied(&Shell), 1);
    let Keys: Vec<Value> = Line
        .State
        .Operations("Input")
        .iter()
        .map(|(_, Operation)| Operation["Key"].clone())
        .collect();
    assert!(!Keys.is_empty());
    assert!(Keys.iter().all(|Key| *Key == "Job:1"), "{Keys:?}");
    let Resize = JobInteractionRequest {
        Sequence: "2".into(),
        Operation: json!({"Kind":"Resize","Size":{"Rows":50,"Columns":160}}),
    };
    Fixture
        .Host
        .InteractJob(&Owner, &Session, &Shell, &Resize)
        .await
        .unwrap();
    assert_eq!(Line.State.Operations("Resize")[0].1["Key"], "Job:2");

    // An operator attaches by the Job's ID: the shell is listed, its output
    // so far is there to read, and the operator's own keys pass unchanged.
    let Listed = Fixture
        .Host
        .Workspace
        .ListShells(&Owner, &Prism.Id)
        .await
        .unwrap();
    assert_eq!(Listed.Items.len(), 1);
    assert_eq!(Listed.Items[0].Id, Shell);
    assert_eq!(
        Listed.Items[0].Size,
        PtySize {
            Rows: 50,
            Columns: 160
        }
    );
    let Read = |After: &str| {
        DeviceShellOperation::Read(DeviceShellRead {
            Kind: "Read".into(),
            After: After.into(),
            WaitMilliseconds: 0,
        })
    };
    let Attached = Fixture
        .Host
        .OperateShell(&Owner, &Prism.Id, &Shell, &Read("0"))
        .await
        .unwrap();
    assert!(Decode(&Attached.Data).contains("ready"));
    assert!(Decode(&Attached.Data).contains("make"));
    let Typed = DeviceShellOperation::Input(DeviceShellInput {
        Kind: "Input".into(),
        Key: "Operator:7".into(),
        Data: Encode("make test\n"),
    });
    let Once = Fixture
        .Host
        .OperateShell(&Owner, &Prism.Id, &Shell, &Typed)
        .await
        .unwrap();
    let Again = Fixture
        .Host
        .OperateShell(&Owner, &Prism.Id, &Shell, &Typed)
        .await
        .unwrap();
    assert_eq!(Once, Again);
    assert_eq!(Line.State.Applied(&Shell), 3);
    assert_eq!(
        Line.State.Operations("Input").last().unwrap().1["Key"],
        "Operator:7"
    );
    // The Session sees what the operator typed.
    let Seen = Fixture
        .Host
        .ObserveJob(&Owner, &Session, &Shell, 0)
        .await
        .unwrap();
    assert!(Seen.Text.contains("make test"));
    // Reads from where the operator left off see only what is new.
    let Later = Fixture
        .Host
        .OperateShell(&Owner, &Prism.Id, &Shell, &Read(&Once.NextCursor))
        .await
        .unwrap();
    assert_eq!(Later.Data, "");

    // Detaching is reading no more: the shell and its Job go on, and the
    // Session keeps using it.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        Fixture
            .Host
            .Job(&Owner, &Session, &Shell)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Running
    );
    Fixture
        .Host
        .InteractJob(
            &Owner,
            &Session,
            &Shell,
            &JobInteractionRequest {
                Sequence: "3".into(),
                Operation: json!({"Kind":"Input","Data":Encode("exit\n")}),
            },
        )
        .await
        .unwrap();
    let Ended = Fixture.Finished(&Session, &Shell, 20).await;
    assert_eq!(Ended.Summary.State, JobState::Completed, "{Ended:?}");
    let Text = Ended.Outcome.unwrap().Content["Text"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        Text.contains("make test") && Text.contains("exit"),
        "{Text}"
    );

    // An operator's operations are reads, inputs, resizes and stops.
    let Refused = Fixture
        .Host
        .OperateShell(
            &Owner,
            &Prism.Id,
            &Shell,
            &DeviceShellOperation::List(DeviceShellListing {
                Kind: "List".into(),
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(Refused.Code, "Request.Invalid");
    Fixture.Stop().await;
}

#[tokio::test]
async fn ShellsEndByCancellationOperatorStopOrLossOnTheDevice() {
    let Fixture = Fixture::New(8).await;
    let Prism = Fixture.Join("prism", &[], None, true).await;
    let Line = Fixture.Connect(&Prism).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;
    let Running = |Job: &JobView| Job.Summary.State == JobState::Running;

    // Cancelling the Job stops its shell.
    let Cancelled = Fixture
        .Started(&Session, "Shell", json!({"Device":"prism"}))
        .await;
    Fixture.Job(&Session, &Cancelled, Running, 10).await;
    Fixture
        .Host
        .CancelJob(&Owner, &Session, &Cancelled)
        .await
        .unwrap();
    let Ended = Fixture.Finished(&Session, &Cancelled, 20).await;
    assert_ne!(Ended.Summary.State, JobState::Completed, "{Ended:?}");
    assert!(
        Line.State
            .Operations("Stop")
            .iter()
            .any(|(Shell, _)| *Shell == Cancelled)
    );

    // An operator stops a Session's shell; its Job ends with the shell.
    let Stopped = Fixture
        .Started(&Session, "Shell", json!({"Device":"prism"}))
        .await;
    Fixture.Job(&Session, &Stopped, Running, 10).await;
    let View = Fixture
        .Host
        .OperateShell(
            &Owner,
            &Prism.Id,
            &Stopped,
            &DeviceShellOperation::Stop(DeviceShellStop {
                Kind: "Stop".into(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(View.State, PtyState::Cancelled);
    let Ended = Fixture.Finished(&Session, &Stopped, 20).await;
    let Outcome = Ended.Outcome.unwrap();
    assert!(Outcome.IsError);
    assert_eq!(Outcome.Content["State"], "Cancelled");

    // A device that lost the shell, as after a restart, fails its Job.
    let Lost = Fixture
        .Started(&Session, "Shell", json!({"Device":"prism"}))
        .await;
    Fixture.Job(&Session, &Lost, Running, 10).await;
    Line.State.Restart();
    let Ended = Fixture.Finished(&Session, &Lost, 20).await;
    let Outcome = Ended.Outcome.clone().unwrap();
    assert!(Outcome.IsError, "{Ended:?}");
    assert_eq!(Code(&Outcome.Content), "Shell.Lost");
    Fixture.Stop().await;
}

#[tokio::test]
async fn AnOperatorOpensAShellOfTheirOwn() {
    let Fixture = Fixture::New(8).await;
    let Prism = Fixture.Join("prism", &[], None, true).await;
    let Line = Fixture.Connect(&Prism).await;
    let View = Fixture
        .Host
        .OpenShell(
            &Owner,
            &Prism.Id,
            &DeviceShellStart {
                Program: Some("/bin/zsh".into()),
                Cwd: Some("/srv".into()),
                Size: PtySize {
                    Rows: 24,
                    Columns: 80,
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(View.State, PtyState::Running);
    assert_eq!(View.Program, "/bin/zsh");
    assert_eq!(View.Cwd, "/srv");
    let Opened = Line.State.Operations("Open");
    assert_eq!(Opened.len(), 1);
    assert_eq!(Opened[0].0, View.Id);
    assert_eq!(
        Fixture
            .Host
            .ListShells(&Owner, &Prism.Id)
            .await
            .unwrap()
            .Items[0]
            .Id,
        View.Id
    );
    // An operator reaches only devices of their own.
    let Missing = Fixture
        .Host
        .ListShells(&Owner, "0b4c0d5e-absent")
        .await
        .unwrap_err();
    assert_eq!(Missing.Code, "Device.NotFound");
    Fixture.Stop().await;
}

/// A Session in a folder of `Device` whose Run began the same file write
/// twice, under the calls `first` and `second`, before any reached the device.
async fn TwoFolderWrites(Fixture: &Fixture, Device: &str) -> (String, RunView, ToolPreview) {
    use ArmillaryServerPorts::{Digest, FilePreview, ToolAttributePolicy, ToolJournal};
    let Folder = Fixture
        .Host
        .OpenFolder(
            &Owner,
            Device,
            &FolderOpen {
                Path: "/work".into(),
                Mode: None,
            },
        )
        .await
        .unwrap();
    Fixture.Recipe("Folder", None).await;
    let Session = Fixture
        .Host
        .CreateSession(
            &Owner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Folder".into(),
                    Revision: 1,
                }
                .into(),
                WorkspaceId: Folder.Id,
            },
        )
        .await
        .unwrap()
        .Id;
    let (Run, _) = Fixture
        .Host
        .Store
        .AcceptRun(
            &Session,
            "key",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "write".into(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Preview = FilePreview(FileChangePreview {
        Path: "proof.txt".into(),
        Operation: "Create".into(),
        BeforeVersion: "Missing".into(),
        BeforeSha256: String::new(),
        AfterSha256: Digest(b"proof"),
        BeforeSize: "0".into(),
        AfterSize: "5".into(),
        Diff: "--- /dev/null\n+++ b/proof.txt\n@@ -0,0 +1,1 @@\n+proof\n".into(),
    });
    for Id in ["first", "second"] {
        let Call = ToolCall {
            Id: Id.into(),
            Name: "Write".into(),
            Arguments: json!({"Path":"proof.txt","Content":"proof","ExpectedVersion":"Missing"}),
        };
        Fixture
            .Host
            .Store
            .Journal(&Session, &Run.Id)
            .BeginPreparedCall(
                &Call,
                &SideEffect::Reconcile,
                Some(&Preview),
                &ToolAttributePolicy::Plain(&Call.Name),
            )
            .await
            .unwrap();
    }
    (Session, Run, Preview)
}

#[tokio::test]
async fn RecallAfterHostRestartOnlySettlesTheOriginalFolderEffect() {
    use ArmillaryServerCore::{Host, HostExtensions};
    use ArmillaryServerPorts::{Digest, StableJson};
    use std::time::Duration;
    let Fixture = Fixture::New(2).await;
    let Device = Fixture.Join("Laptop", &[], None, false).await;
    let Other = Fixture.Join("Other", &[], None, false).await;
    let (Session, Run, Preview) = TwoFolderWrites(&Fixture, &Device.Id).await;
    let Config = Fixture.Host.Config.clone();
    let _Directory = Fixture.Directory.clone();
    Fixture.Host.Stop().await;
    Fixture.Host.Store.Close().await;
    drop(Fixture);
    let Reopened = Host::Open(
        Config,
        HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert!(
        Reopened
            .Meta()
            .Features
            .iter()
            .any(|Name| Name == "DeviceRecall")
    );
    assert_eq!(
        Reopened.Store.Run(&Run.Id).await.unwrap().State,
        RunState::ReconcileRequired
    );
    assert!(
        Reopened
            .Store
            .UnresolvedFolderCalls(&Other.Id)
            .await
            .unwrap()
            .is_empty()
    );
    let mut Stream = Reopened
        .DeviceCalls(&Owner, &Device.Id, None)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), Stream.Next())
            .await
            .is_err()
    );
    Stream.Recall().await.unwrap();
    let Next = async |Stream: &mut ArmillaryServerCore::DeviceStream| {
        tokio::time::timeout(Duration::from_secs(2), Stream.Next())
            .await
            .unwrap()
            .unwrap()
    };
    let First = Next(&mut Stream).await;
    let Second = Next(&mut Stream).await;
    assert_eq!(First.Kind, DeviceCallKind::Recall);
    assert!(First.Call.is_none() && First.Preview.is_none() && First.Path.is_none());
    assert_eq!(
        First.Id,
        Digest(&StableJson::ToVec(&json!([Session, Run.Id, "first"])).unwrap())
    );
    let Unknown = serde_json::from_value(
        json!({"Fault":{"Code":"Tool.EffectUnknown","Unknown":true,"Message":"no result"}}),
    )
    .unwrap();
    Reopened
        .ReplyDeviceCall(&Owner, &Device.Id, &First.Id, Unknown)
        .await
        .unwrap();
    let Missing = serde_json::from_value(
        json!({"Fault":{"Code":"Workspace.Offline","Message":"never delivered"}}),
    )
    .unwrap();
    Reopened
        .ReplyDeviceCall(&Owner, &Device.Id, &Second.Id, Missing)
        .await
        .unwrap();
    assert_eq!(
        Reopened
            .Store
            .RunEffect(&Run.Id, "second")
            .await
            .unwrap()
            .Result
            .unwrap()
            .Content["Error"]["Code"],
        "Workspace.Offline"
    );
    assert_eq!(
        Reopened.Store.Run(&Run.Id).await.unwrap().State,
        RunState::ReconcileRequired
    );
    drop(Stream);
    let mut Stream = Reopened
        .DeviceCalls(&Owner, &Device.Id, None)
        .await
        .unwrap();
    Stream.Recall().await.unwrap();
    assert_eq!(Next(&mut Stream).await, First);
    let mut Result = ToolResult {
        Skill: None,
        CallId: "first".into(),
        Name: "Write".into(),
        Content: json!({"Version":"a".repeat(64)}),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
    };
    assert!(
        Reopened
            .Store
            .ReconcileDevice(&Device.Id, &Run.Id, &Result)
            .await
            .is_err()
    );
    Result.Receipt = Some(
        FileChangeReceipt {
            Preview,
            AfterVersion: "a".repeat(64),
            Outcome: "Applied".into(),
        }
        .into(),
    );
    assert!(
        Reopened
            .Store
            .ReconcileDevice(&Other.Id, &Run.Id, &Result)
            .await
            .is_err()
    );
    let Saved: DeviceReply = serde_json::from_value(json!({"Result":Result})).unwrap();
    Reopened
        .ReplyDeviceCall(&Owner, &Device.Id, &First.Id, Saved.clone())
        .await
        .unwrap();
    assert!(
        Reopened
            .ReplyDeviceCall(&Owner, &Device.Id, &First.Id, Saved)
            .await
            .is_err()
    );
    assert_eq!(
        Reopened
            .Store
            .RunEffect(&Run.Id, "first")
            .await
            .unwrap()
            .Result,
        Some(Result)
    );
    assert_eq!(
        Reopened.Store.Run(&Run.Id).await.unwrap().State,
        RunState::Interrupted
    );
    assert!(
        Reopened
            .Store
            .Events(&Session, 0, 100)
            .await
            .unwrap()
            .iter()
            .any(|Event| Event.Payload["Source"] == "DeviceReceipt")
    );
    drop(Stream);
    Reopened.Stop().await;
}

/// A folder mounted read-only on either side is read-only: the Host cannot
/// lift the device's mode, its Sessions get no tool that changes files or runs
/// commands, and the device is never asked to change one.
#[tokio::test]
async fn AReadOnlyMountOnEitherSideOffersItsSessionsNoChange() {
    let Fixture = Fixture::New(1).await;
    let View = Fixture.Join("Laptop", &[], None, false).await;
    let Open = |Mode| FolderOpen {
        Path: "/work".into(),
        Mode,
    };
    let Set = |Folder: &str, Mode| {
        let (Host, Device, Folder) = (Fixture.Host.clone(), View.Id.clone(), Folder.to_owned());
        async move {
            Host.SetFolderMode(&Owner, &Device, &Folder, &FolderModeChange { Mode })
                .await
                .unwrap()
        }
    };
    let Modes = |Folder: &Folder| {
        (
            Folder.Mode.clone(),
            Folder.HostMode.clone(),
            Folder.DeviceMode.clone(),
        )
    };
    let Folder = Fixture
        .Host
        .OpenFolder(&Owner, &View.Id, &Open(Some(FolderMode::ReadOnly)))
        .await
        .unwrap();
    assert_eq!(
        Modes(&Folder),
        (Some(FolderMode::ReadOnly), None, Some(FolderMode::ReadOnly))
    );
    let Kept = Set(&Folder.Id, FolderMode::ReadWrite).await;
    assert_eq!(Kept.Mode, Some(FolderMode::ReadOnly));
    // The device mounts it read-write again; the Host's side then decides.
    let Opened = Fixture
        .Host
        .OpenFolder(&Owner, &View.Id, &Open(None))
        .await
        .unwrap();
    assert_eq!(Modes(&Opened), (None, None, None));
    let Locked = Set(&Folder.Id, FolderMode::ReadOnly).await;
    assert_eq!(
        Modes(&Locked),
        (Some(FolderMode::ReadOnly), Some(FolderMode::ReadOnly), None)
    );
    let Listed = Fixture.Device(&View.Id).await;
    assert_eq!(
        Listed
            .Folders
            .iter()
            .find(|Listed| Listed.Id == Folder.Id)
            .unwrap()
            .Mode,
        Some(FolderMode::ReadOnly)
    );

    Fixture
        .Host
        .PublishConfig(
            &Owner,
            "Recipes",
            0,
            json!({"Id":"Mounted","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read","Write","Edit","Exec"],"RequireApproval":["Write","Edit","Exec"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":60}}),
        )
        .await
        .unwrap();
    let Session = Fixture
        .Host
        .CreateSession(
            &Owner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Mounted".into(),
                    Revision: 1,
                }
                .into(),
                WorkspaceId: Folder.Id.clone(),
            },
        )
        .await
        .unwrap()
        .Id;
    let Device = Fixture.Connect(&View).await;
    let Run = Fixture
        .Ask(
            &Session,
            "Write",
            json!({"Path":"proof.txt","Content":"proof","ExpectedVersion":"Missing"}),
        )
        .await;
    let Result = Fixture.Result(&Session, &Run, "Write").await;
    assert_eq!(Result["IsError"], true, "{Result}");
    let Frozen = Fixture.Host.RunSnapshot(&Owner, &Run).await.unwrap();
    let Allowed = &Frozen.Recipe.Permissions.AllowedTools;
    {
        let Name = "Read";
        assert!(Allowed.iter().any(|Tool| Tool == Name), "{Allowed:?}");
    }
    for Name in ["Write", "Edit", "Exec"] {
        assert!(!Allowed.iter().any(|Tool| Tool == Name), "{Allowed:?}");
    }
    assert!(
        !Device
            .State
            .Calls
            .lock()
            .unwrap()
            .iter()
            .any(|Call| Call.Call.as_ref().is_some_and(|Call| Call.Name == "Write"))
    );
    Device.Disconnect();
    Fixture.Stop().await;
}

async fn Phones(Fixture: &Fixture, Session: &str) -> Value {
    let Run = Fixture.Ask(Session, "ListPhones", json!({})).await;
    let Result = Fixture.Result(Session, &Run, "ListPhones").await;
    assert_eq!(Result["IsError"], false, "{Result}");
    Result["Content"]["Phones"].clone()
}

#[tokio::test]
async fn PhoneInventoryRequiresExactGrantsAndIntersectsTheNodePolicy() {
    let Fixture = Fixture::New(8).await;
    let Apps = json!([{"Package":"org.example.test","Actions":["Observe"]}]);
    let Entries = [1, 2].map(|Number| {
        json!({
            "Trust":"a".repeat(64),"Registration":format!("23456789-1234-4abc-8123-{Number:012}"),
            "Kind":"Emulator","State":"Connected","Name":format!("Test{Number}"),
            "ConnectionId":format!("12345678-1234-4abc-8123-{Number:012}"),
            "Applications":Apps
        })
    });
    let (Calls, _Receiver) = tokio::sync::mpsc::channel(1);
    let _Link = Fixture
        .Host
        .Store
        .ConnectMobile(
            Owner.Owner(),
            "mobile",
            "local",
            Calls,
            serde_json::from_value(json!(Entries)).unwrap(),
        )
        .unwrap();
    assert!(
        Fixture
            .Host
            .Store
            .Devices(Owner.Owner())
            .await
            .unwrap()
            .is_empty()
    );
    use ArmillaryStore::Phones::{Change, Stage};
    let Store = &Fixture.Host.Store;
    let OwnerId = Owner.Owner();
    let List = Store.PhoneCandidates(OwnerId).await.unwrap();
    let Claim = Change {
        Request: "claim",
        Target: None,
        Token: Some(&List[1].Token),
    };
    let Stage::Pending { Phone, Next, .. } = Store.BeginPhoneChange(OwnerId, &Claim).await.unwrap()
    else {
        panic!()
    };
    let Id = &Phone;
    Store
        .FinishPhoneChange(OwnerId, &Claim, Id, Next.as_ref())
        .await
        .unwrap();
    Fixture.Recipe("Legacy", None).await;
    Fixture
        .Recipe(
            "All",
            Some(json!([{"Device":"*","Abilities":["Shell","Commands"]}])),
        )
        .await;
    for Id in ["Legacy", "All"] {
        assert_eq!(
            Phones(&Fixture, &Fixture.Session(Id).await).await,
            json!([])
        );
    }
    let mut Recipe = Store.Config("Recipes", "Legacy", 1).await.unwrap();
    Recipe["Id"] = json!("Exact");
    Recipe["Devices"] = json!([]);
    Recipe["Phones"] = json!([{"PhoneId":Id,"BindingRevision":1,"Applications":Apps}]);
    Fixture
        .Host
        .PublishConfig(&Owner, "Recipes", 0, Recipe)
        .await
        .unwrap();
    assert!(Listed(&Fixture, "Exact").await.is_empty());
    let Session = Fixture.Session("Exact").await;
    assert_eq!(
        Phones(&Fixture, &Session).await,
        json!([{"PhoneId":Id,"Kind":"Emulator","Name":"Test2",
        "State":"Connected","Applications":Apps}])
    );
    let mut Revision = Fixture
        .Host
        .Store
        .Config("Recipes", "Exact", 1)
        .await
        .unwrap();
    Revision["Revision"] = json!(2);
    let mut NoTool = Revision.clone();
    NoTool["Permissions"]["AllowedTools"] =
        json!(["StartJob", "GetJob", "CancelJob", "ListDevices"]);
    Fixture
        .Host
        .PublishConfig(&Owner, "Recipes", 1, NoTool)
        .await
        .unwrap();
    assert_eq!(Phones(&Fixture, &Session).await, json!([]));
    Revision["Revision"] = json!(3);
    Revision["Phones"] = json!([]);
    Fixture
        .Host
        .PublishConfig(&Owner, "Recipes", 2, Revision)
        .await
        .unwrap();
    assert_eq!(Phones(&Fixture, &Session).await, json!([]));
}
