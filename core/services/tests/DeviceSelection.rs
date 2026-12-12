//! The device a remote command runs on: chosen by name or by what it needs,
//! among devices that are active, online and allow the program; program
//! allowances that follow the device's report; a device that stays away
//! after approval; and permission rules that name a device.
#[path = "Support/DeviceFixture.rs"]
mod DeviceFixture;
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use DeviceFixture::*;
use serde_json::{Value, json};
use std::{sync::atomic::Ordering, time::Duration};

fn Chosen(Approval: &Value) -> &str {
    Approval["Preview"]["Job"]["Prepared"]["Device"]["Name"]
        .as_str()
        .unwrap()
}
fn Infer(Extra: Value) -> Value {
    let mut Input = json!({"Program":"infer","Arguments":["--model","m"]});
    Input
        .as_object_mut()
        .unwrap()
        .extend(Extra.as_object().unwrap().clone());
    Input
}

#[tokio::test]
async fn NeedsChooseTheLeastBusyQualifiedDeviceThenTheLowestNumber() {
    let Fixture = Fixture::New(8).await;
    let Cpu = Fixture.Join("cpu", &["infer"], None, false).await;
    let First = Fixture
        .Join("first", &["infer"], Some(32 * Gib), false)
        .await;
    let Second = Fixture
        .Join("second", &["infer"], Some(32 * Gib), false)
        .await;
    let Away = Fixture
        .Join("away", &["infer"], Some(96 * Gib), false)
        .await;
    let Unallowed = Fixture
        .Join("unallowed", &["infer"], Some(96 * Gib), false)
        .await;
    let mut Lines = vec![];
    for Device in [&Cpu, &First, &Second, &Away] {
        let Allowed = Fixture.Allow(Device, &["infer"]).await;
        if Device.Id != Away.Id {
            Lines.push(Fixture.Connect(&Allowed).await);
        }
    }
    let _UnallowedLine = Fixture.Connect(&Unallowed).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;

    // Two qualified devices without Jobs: the lower number.
    Lines[1].State.Hold.store(true, Ordering::SeqCst);
    let (Run, Approval) = Fixture
        .Prepared(
            &Session,
            "RemoteCommand",
            Infer(json!({"Needs":{"Gpu":true}})),
        )
        .await;
    assert_eq!(Chosen(&Approval), "first");
    Fixture.Approve(&Approval).await;
    let Busy = Fixture.Result(&Session, &Run, "StartJob").await["Content"]["JobId"]
        .as_str()
        .unwrap()
        .to_owned();
    Fixture
        .Job(
            &Session,
            &Busy,
            |Job| Job.Summary.State == JobState::Running,
            10,
        )
        .await;
    let Deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while Lines[1].State.Received(DeviceCallKind::Run).is_empty() {
        assert!(tokio::time::Instant::now() < Deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(Fixture.Device(&First.Id).await.Jobs, 1);

    // The device that runs a Job now loses to the one that runs none.
    let (Run, Approval) = Fixture
        .Prepared(
            &Session,
            "RemoteCommand",
            Infer(json!({"Needs":{"Gpu":true}})),
        )
        .await;
    assert_eq!(Chosen(&Approval), "second");
    assert_eq!(
        Approval["Preview"]["Job"]["Prepared"]["Device"]["Number"],
        3
    );
    Fixture.Deny(&Session, &Run, &Approval).await;
    // Memory alone: every device has 16 GiB; the CPU-only one has the lowest number.
    let (Run, Approval) = Fixture
        .Prepared(
            &Session,
            "RemoteCommand",
            Infer(json!({"Needs":{"MinMemoryBytes":8 * Gib}})),
        )
        .await;
    assert_eq!(Chosen(&Approval), "cpu");
    Fixture.Deny(&Session, &Run, &Approval).await;
    // Only the two away and unallowed devices have 96 GiB of GPU memory.
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":Infer(json!({"Needs":{"MinGpuMemoryBytes":64 * Gib}}))}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NoneAvailable");
    // A command names a device or what it needs, not both.
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":Infer(json!({"Device":"cpu","Needs":{}}))}),
        )
        .await;
    assert_eq!(Code(&Refused), "Request.Invalid", "{Refused}");
    Lines[1].State.Hold.store(false, Ordering::SeqCst);
    Fixture.Stop().await;
}

#[tokio::test]
async fn WithoutACandidateTheRefusalNamesWhatEachDeviceLacks() {
    let Fixture = Fixture::New(8).await;
    let Small = Fixture
        .Join("small", &["infer"], Some(24 * Gib), false)
        .await;
    let Away = Fixture
        .Join("away", &["infer"], Some(96 * Gib), false)
        .await;
    let Unallowed = Fixture
        .Join("unallowed", &["infer"], Some(96 * Gib), false)
        .await;
    let Revoked = Fixture
        .Join("revoked", &["infer"], Some(96 * Gib), false)
        .await;
    let Small = Fixture.Allow(&Small, &["infer"]).await;
    Fixture.Allow(&Away, &["infer"]).await;
    let Revoked = Fixture.Allow(&Revoked, &["infer"]).await;
    let _SmallLine = Fixture.Connect(&Small).await;
    let _UnallowedLine = Fixture.Connect(&Unallowed).await;
    let _RevokedLine = Fixture.Connect(&Revoked).await;
    Fixture
        .Host
        .RevokeDevice(&Owner, &Revoked.Id)
        .await
        .unwrap();
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;

    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":Infer(json!({"Needs":{"MinGpuMemoryBytes":80 * Gib}}))}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NoneAvailable", "{Refused}");
    assert_eq!(
        Refused["Params"]["Reasons"],
        json!([
            "#1 small: GpuMemory",
            "#2 away: Offline",
            "#3 unallowed: Program",
            "#4 revoked: Membership, Offline",
        ])
    );
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":Infer(json!({"Needs":{"Gpu":true,"MinMemoryBytes":64 * Gib,"Platform":"Windows"}}))}),
        )
        .await;
    assert_eq!(
        Refused["Params"]["Reasons"][0],
        "#1 small: Memory, Platform"
    );
    // A device named outright is held to the same conditions.
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":Infer(json!({"Device":"#4"}))}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NoneAvailable");
    assert_eq!(
        Refused["Params"]["Reasons"],
        json!(["#4 revoked: Membership, Offline"])
    );
    Fixture.Stop().await;
}

#[tokio::test]
async fn AProgramRunsOnlyWhereTheOperatorAllowedIt() {
    let Fixture = Fixture::New(8).await;
    let Prism = Fixture
        .Join("prism", &["infer", "train"], None, false)
        .await;
    let _Line = Fixture.Connect(&Prism).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;

    // Registered on the device, not yet allowed in the Host.
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":Infer(json!({"Device":"prism"}))}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NoneAvailable", "{Refused}");
    assert_eq!(Refused["Params"]["Reasons"], json!(["#1 prism: Program"]));

    let Prism = Fixture.Allow(&Prism, &["infer"]).await;
    assert_eq!(
        Prism
            .Programs
            .iter()
            .map(|Program| (Program.Name.as_str(), Program.Allowed))
            .collect::<Vec<_>>(),
        [("infer", true), ("train", false)]
    );
    let (Run, Approval) = Fixture
        .Prepared(&Session, "RemoteCommand", Infer(json!({"Device":"prism"})))
        .await;
    assert_eq!(Chosen(&Approval), "prism");
    Fixture.Approve(&Approval).await;
    let Result = Fixture.Result(&Session, &Run, "StartJob").await;
    let Job = Result["Content"]["JobId"].as_str().unwrap().to_owned();
    let Done = Fixture.Finished(&Session, &Job, 20).await;
    assert_eq!(Done.Summary.State, JobState::Completed, "{Done:?}");
    assert_eq!(Done.Outcome.unwrap().Content["Stdout"], "ran on prism");
    // The other registered program stays refused.
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":{"Program":"train","Arguments":[],"Device":"prism"}}),
        )
        .await;
    assert_eq!(Refused["Params"]["Reasons"], json!(["#1 prism: Program"]));
    Fixture.Stop().await;
}

#[tokio::test]
async fn AChangedProgramLosesItsAllowance() {
    let Fixture = Fixture::New(8).await;
    let Prism = Fixture
        .Join("prism", &["infer", "train"], None, false)
        .await;
    let Prism = Fixture.Allow(&Prism, &["infer", "train"]).await;
    let Line = Fixture.Connect(&Prism).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;

    // `infer` was replaced: the next report carries another digest.
    let mut Report = Capabilities(&["infer", "train"], None, false, "1");
    Report.Programs[0].Sha256 = Sha("infer", "2");
    let Renewed = Fixture
        .Host
        .RenewDeviceLease(
            &Owner,
            &Prism.Id,
            &DeviceLease {
                Platform: DevicePlatform::Linux,
                CapabilitiesDigest: Some(ArmillaryServerPorts::Digest(b"report-2")),
                Capabilities: Some(Report),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Renewed
            .Programs
            .iter()
            .map(|Program| (Program.Name.as_str(), Program.Allowed))
            .collect::<Vec<_>>(),
        [("infer", false), ("train", true)]
    );
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":Infer(json!({"Device":"prism"}))}),
        )
        .await;
    assert_eq!(Code(&Refused), "Device.NoneAvailable", "{Refused}");
    assert_eq!(Refused["Params"]["Reasons"], json!(["#1 prism: Program"]));

    // Allowed again with its new digest, it runs.
    Line.State
        .Sha
        .lock()
        .unwrap()
        .insert("infer".into(), Sha("infer", "2"));
    Fixture.Allow(&Renewed, &["infer", "train"]).await;
    let (Run, Approval) = Fixture
        .Prepared(&Session, "RemoteCommand", Infer(json!({"Device":"prism"})))
        .await;
    Fixture.Deny(&Session, &Run, &Approval).await;

    // A program that changed before the device reported it is refused when
    // its preview shows the other digest.
    Line.State
        .Sha
        .lock()
        .unwrap()
        .insert("infer".into(), Sha("infer", "3"));
    let Refused = Fixture
        .Refused(
            &Session,
            "StartJob",
            json!({"Kind":"RemoteCommand","Input":Infer(json!({"Device":"prism"}))}),
        )
        .await;
    assert_eq!(Code(&Refused), "Execution.Changed", "{Refused}");
    Fixture.Stop().await;
}

/// Starts a Job that holds the Session's one running place until released.
async fn Blocking(Fixture: &Fixture, Session: &str, Line: &FakeDevice) -> String {
    Line.State.Hold.store(true, Ordering::SeqCst);
    let Job = Fixture
        .Started(Session, "RemoteCommand", Infer(json!({"Device":"blocker"})))
        .await;
    let Deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while Line.State.Received(DeviceCallKind::Run).len()
        < Fixture.Device(&Line.Id).await.Jobs as usize
    {
        assert!(tokio::time::Instant::now() < Deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Job
}

#[tokio::test]
async fn AnApprovedCommandWaitsForItsDeviceAndEndsWhenItStaysAway() {
    let Fixture = Fixture::With(8, 1).await;
    let Blocker = Fixture.Join("blocker", &["infer"], None, false).await;
    let Prism = Fixture.Join("prism", &["infer"], None, false).await;
    let Blocker = Fixture.Allow(&Blocker, &["infer"]).await;
    let Prism = Fixture.Allow(&Prism, &["infer"]).await;
    let BlockerLine = Fixture.Connect(&Blocker).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;

    // A device that went away before the approval is checked again when the
    // approval is given: no Job starts.
    let Line = Fixture.Connect(&Prism).await;
    let (Run, Approval) = Fixture
        .Prepared(&Session, "RemoteCommand", Infer(json!({"Device":"prism"})))
        .await;
    Line.Disconnect();
    Fixture.Offline(&Prism.Id).await;
    Fixture.Approve(&Approval).await;
    let Result = Fixture.Result(&Session, &Run, "StartJob").await;
    assert_eq!(Code(&Result["Content"]["Error"]), "Device.NoneAvailable");
    assert_eq!(
        Result["Content"]["Error"]["Params"]["Reasons"],
        json!(["#2 prism: Offline"])
    );
    let Line = Fixture.Connect(&Prism).await;

    // An approved Job waits behind another; its device goes away and comes
    // back within a minute: the command runs once.
    let First = Blocking(&Fixture, &Session, &BlockerLine).await;
    let Waiting = Fixture
        .Started(&Session, "RemoteCommand", Infer(json!({"Device":"prism"})))
        .await;
    assert_eq!(
        Fixture
            .Host
            .Job(&Owner, &Session, &Waiting)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Queued
    );
    Line.Disconnect();
    Fixture.Offline(&Prism.Id).await;
    drop(Line);
    BlockerLine.State.Release();
    Fixture.Finished(&Session, &First, 20).await;
    Fixture
        .Job(
            &Session,
            &Waiting,
            |Job| Job.Summary.State == JobState::Running,
            10,
        )
        .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let Line = Fixture.Connect(&Prism).await;
    let Done = Fixture.Finished(&Session, &Waiting, 20).await;
    assert_eq!(Done.Summary.State, JobState::Completed, "{Done:?}");
    assert_eq!(Done.Outcome.unwrap().Content["Stdout"], "ran on prism");
    assert_eq!(Line.State.Received(DeviceCallKind::Run).len(), 1);

    // The device goes away and stays away: the Job ends offline after a
    // minute, without running.
    let Second = Blocking(&Fixture, &Session, &BlockerLine).await;
    let Waiting = Fixture
        .Started(&Session, "RemoteCommand", Infer(json!({"Device":"prism"})))
        .await;
    Line.Disconnect();
    Fixture.Offline(&Prism.Id).await;
    BlockerLine.State.Release();
    Fixture.Finished(&Session, &Second, 20).await;
    let Begun = tokio::time::Instant::now();
    let Ended = Fixture.Finished(&Session, &Waiting, 90).await;
    assert!(Begun.elapsed() >= Duration::from_secs(50), "{Ended:?}");
    let Outcome = Ended.Outcome.clone().unwrap();
    assert!(Outcome.IsError, "{Ended:?}");
    assert_eq!(Code(&Outcome.Content), "Workspace.Offline");
    assert_eq!(Line.State.Received(DeviceCallKind::Run).len(), 1);
    Fixture.Stop().await;
}

#[tokio::test]
async fn PermissionRulesApplyToTheDevicesTheyName() {
    let Fixture = Fixture::New(8).await;
    let Prism = Fixture.Join("prism", &["infer"], None, true).await;
    let Lilies = Fixture.Join("lilies", &["infer"], None, true).await;
    let Prism = Fixture.Allow(&Prism, &["infer"]).await;
    let Lilies = Fixture.Allow(&Lilies, &["infer"]).await;
    let _PrismLine = Fixture.Connect(&Prism).await;
    let _LiliesLine = Fixture.Connect(&Lilies).await;
    Fixture.Recipe("Open", None).await;
    let Session = Fixture.Session("Open").await;
    let Rule = |Rule: Value| PermissionRuleCreate {
        Rule: serde_json::from_value(Rule).unwrap(),
        WorkspaceId: "work".into(),
        SessionId: None,
    };
    Fixture
        .Host
        .AddPermissionRule(
            &Owner,
            &Rule(json!({"Tool":"Exec","Program":"infer","Device":"#1"})),
        )
        .await
        .unwrap();

    // `infer` on #1 is approved by the rule and runs; on #2 it is asked.
    let (Run, Approval) = Fixture
        .Prepared(&Session, "RemoteCommand", Infer(json!({"Device":"prism"})))
        .await;
    assert_eq!(Approval["Status"], "Approved", "{Approval}");
    assert_eq!(Approval["Decider"]["Kind"], "PermissionRule");
    assert_eq!(Approval["Decider"]["Rule"]["Device"], "#1");
    Fixture.Result(&Session, &Run, "StartJob").await;
    let (Run, Approval) = Fixture
        .Prepared(&Session, "RemoteCommand", Infer(json!({"Device":"#2"})))
        .await;
    assert_eq!(Approval["Status"], "Pending", "{Approval}");
    // The rules it suggests name the device it runs on.
    assert_eq!(Approval["SuggestedRules"][0]["Device"], "#2", "{Approval}");
    Fixture.Deny(&Session, &Run, &Approval).await;
    // A rule that names no device applies to every device.
    Fixture
        .Host
        .AddPermissionRule(&Owner, &Rule(json!({"Tool":"Exec","Program":"infer"})))
        .await
        .unwrap();
    let (_, Approval) = Fixture
        .Prepared(&Session, "RemoteCommand", Infer(json!({"Device":"#2"})))
        .await;
    assert_eq!(Approval["Status"], "Approved", "{Approval}");
    Fixture.Stop().await;
}
