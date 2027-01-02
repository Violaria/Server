//! A Host with Jobs and a scripted model, and devices the tests play: each
//! joins with its capabilities, opens its call stream and answers the calls
//! of remote commands and shells as a device would.
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

pub(crate) const Owner: Caller = Caller::LocalOwner;
pub(crate) const Gib: u64 = 1 << 30;

/// The call an input of several steps comes to next. `$Last` stands for the
/// observation of the answer before it.
fn Following(Messages: &[Value]) -> Option<Value> {
    let Text = |Message: &Value| -> Value {
        serde_json::from_str(Message["content"].as_str().unwrap_or_default()).unwrap_or_default()
    };
    let (Begin, Plan) = Messages
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, Message)| Message["role"] == "user")
        .map(|(Index, Message)| (Index, Text(Message)))
        .find(|(_, Plan)| Plan["Steps"].is_array())?;
    let Answers: Vec<_> = Messages[Begin..]
        .iter()
        .filter(|Message| Message["role"] == "tool")
        .collect();
    let mut Step = Plan["Steps"][Answers.len()].clone();
    if Step["Arguments"]["ObservationId"] == "$Last" {
        let Answer = Answers.last()?["content"].as_str()?;
        let Id = Answer.split("\"ObservationId\":\"").nth(1)?.get(..36)?;
        Step["Arguments"]["ObservationId"] = json!(Id);
    }
    Some(Step)
}

/// A model that calls the tools its input names and then ends the Run.
async fn Chat(
    axum::extract::State(Requests): axum::extract::State<Requests>,
    Json(Body): Json<Value>,
) -> axum::response::Response {
    Requests.lock().unwrap().push(Body.clone());
    let Messages = Body["messages"].as_array().unwrap();
    let Last = Messages.last().unwrap().clone();
    let Steps = Following(Messages);
    let Request: Value = Steps.clone().unwrap_or_else(|| {
        serde_json::from_str(Last["content"].as_str().unwrap_or_default()).unwrap_or_default()
    });
    let (Delta, Finish) = if (Steps.is_none() && Last["role"] == "tool")
        || Request.get("Tool").is_none()
    {
        (json!({"content":"Accepted result."}), "stop")
    } else {
        (
            json!({"tool_calls":[{"index":0,"id":ArmillaryServerPorts::Id(),"type":"function","function":{"name":Request["Tool"],"arguments":Request["Arguments"].to_string()}}]}),
            "tool_calls",
        )
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":Finish}]})
        ),
    )
        .into_response()
}

type Requests = Arc<Mutex<Vec<Value>>>;
pub(crate) struct Fixture {
    pub Host: Arc<Host>,
    /// Every request the model received.
    pub Requests: Requests,
    Task: tokio::task::JoinHandle<()>,
    pub Directory: Arc<tempfile::TempDir>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.Task.abort();
    }
}

impl Fixture {
    pub(crate) async fn New(ShellsPerSession: u32) -> Self {
        Self::With(ShellsPerSession, 8).await
    }
    /// A Host whose Sessions run at most `running` Jobs at once.
    pub(crate) async fn With(ShellsPerSession: u32, Running: usize) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let Requests = Requests::default();
        let Routes = Router::new()
            .route("/v1/chat/completions", post(Chat))
            .with_state(Requests.clone());
        let Task = tokio::spawn(async move {
            axum::serve(Listener, Routes).await.unwrap();
        });
        let Config: HostConfig = serde_json::from_value(json!({
            "DataDir": Dir.path().join("data"),
            "Workspaces": {"work": Dir.path()},
            "ToolDescriptions": {"Write": "Write a versioned file.", "Edit": "Edit a versioned file."},
            "ShellsPerSession": ShellsPerSession,
            "Jobs": {
                "MaxConcurrent": 8,
                "MaxActivePerSession": 8,
                "MaxRunningPerSession": Running,
                "DeviceDescription": "Run a registered program on a device.",
                "TransferDescription": "Copy files between devices.",
                "ListDevicesDescription": "List the devices.",
                "ListPhonesDescription": "List the phones.",
                "Descriptions": {"StartJob": "Start a Job.", "GetJob": "Get a Job.", "CancelJob": "Cancel a Job."}
            }
        }))
        .unwrap();
        let Host = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        Host.PublishConfig(&Owner, "Instances", 0, json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":4,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
        Host.PublishConfig(&Owner, "Bindings", 0, json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
        crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        Self {
            Host,
            Requests,
            Task,
            Directory: Arc::new(Dir),
        }
    }

    /// Publishes a Recipe whose Sessions start Jobs and list devices; `devices`
    /// is its device grants, absent for none.
    pub(crate) async fn Recipe(&self, Id: &str, Devices: Option<Value>) {
        let mut Recipe = json!({"Id":Id,"Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["StartJob","GetJob","CancelJob","ListDevices","ListPhones"],"RequireApproval":["StartJob"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":60}});
        if let Some(Devices) = Devices {
            Recipe["Devices"] = Devices;
        }
        self.Host
            .PublishConfig(&Owner, "Recipes", 0, Recipe)
            .await
            .unwrap();
    }

    pub(crate) async fn Session(&self, Recipe: &str) -> String {
        self.Host
            .CreateSession(
                &Owner,
                SessionCreate {
                    Anonymous: None,
                    ApprovalMode: None,
                    Worktree: None,
                    Model: None,
                    Controls: None,
                    Recipe: VersionRef {
                        Id: Recipe.into(),
                        Revision: 1,
                    }
                    .into(),
                    WorkspaceId: "work".into(),
                },
            )
            .await
            .unwrap()
            .Id
    }

    /// Starts a Run whose model calls `tool` once.
    pub(crate) async fn Ask(&self, Session: &str, Tool: &str, Arguments: Value) -> String {
        self.Host
            .StartRun(
                &Owner,
                Session,
                &ArmillaryServerPorts::Id(),
                serde_json::from_value(
                    json!({"Input": json!({"Tool":Tool,"Arguments":Arguments}).to_string()}),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .Id
    }

    /// The approval the Run raised, or none when the Run ended without one.
    pub(crate) async fn Raised(&self, Session: &str, Run: &str) -> Option<Value> {
        let Deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let Snapshot = self.Host.Snapshot(&Owner, Session).await.unwrap();
            if let Some(Approval) = Snapshot["Approvals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|Approval| Approval["RunId"] == Run)
            {
                return Some(Approval.clone());
            }
            let State = self.Host.Run(&Owner, Run).await.unwrap().State;
            if matches!(
                State,
                RunState::Completed | RunState::Failed | RunState::Cancelled
            ) {
                return None;
            }
            assert!(
                tokio::time::Instant::now() < Deadline,
                "Run {Run} stays {State:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub(crate) async fn Approve(&self, Approval: &Value) {
        self.Host
            .DecidePreparedApproval(
                &Owner,
                Approval["Id"].as_str().unwrap(),
                "Approve",
                Approval["Preview"]["Digest"].as_str(),
            )
            .await
            .unwrap();
    }

    /// The result of the last call of `tool` once the Run completed.
    pub(crate) async fn Result(&self, Session: &str, Run: &str, Tool: &str) -> Value {
        let Deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let State = self.Host.Run(&Owner, Run).await.unwrap().State;
            if State == RunState::Completed {
                break;
            }
            assert!(
                !matches!(State, RunState::Failed | RunState::Interrupted),
                "Run {Run} ended {State:?}"
            );
            assert!(
                tokio::time::Instant::now() < Deadline,
                "Run {Run} stays {State:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let Snapshot = self.Host.Snapshot(&Owner, Session).await.unwrap();
        Snapshot["Messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|Message| Message["Blocks"].as_array().unwrap())
            .rfind(|Block| Block["ToolResult"]["Name"] == Tool)
            .unwrap_or_else(|| panic!("No result of {Tool}"))["ToolResult"]
            .clone()
    }

    /// Calls `tool` in a Run that ends without approval and returns the fault
    /// of its result.
    pub(crate) async fn Refused(&self, Session: &str, Tool: &str, Arguments: Value) -> Value {
        let Run = self.Ask(Session, Tool, Arguments).await;
        let Approval = self.Raised(Session, &Run).await;
        assert!(Approval.is_none(), "Unexpected approval {Approval:?}");
        let Result = self.Result(Session, &Run, Tool).await;
        assert_eq!(Result["IsError"], true, "{Result}");
        Result["Content"]["Error"].clone()
    }

    /// Starts a Job; returns the approval the Job waits for.
    pub(crate) async fn Prepared(
        &self,
        Session: &str,
        Kind: &str,
        Input: Value,
    ) -> (String, Value) {
        let Run = self
            .Ask(Session, "StartJob", json!({"Kind":Kind,"Input":Input}))
            .await;
        match self.Raised(Session, &Run).await {
            Some(Approval) => (Run, Approval),
            None => panic!(
                "No approval: {}",
                self.Result(Session, &Run, "StartJob").await
            ),
        }
    }

    /// Denies a prepared Job and waits for its Run to end.
    pub(crate) async fn Deny(&self, Session: &str, Run: &str, Approval: &Value) {
        self.Host
            .DecideApproval(&Owner, Approval["Id"].as_str().unwrap(), "Deny")
            .await
            .unwrap();
        self.Result(Session, Run, "StartJob").await;
    }

    /// Starts and approves a Job; returns its ID.
    pub(crate) async fn Started(&self, Session: &str, Kind: &str, Input: Value) -> String {
        let (Run, Approval) = self.Prepared(Session, Kind, Input).await;
        if Approval["Status"] == "Pending" {
            self.Approve(&Approval).await;
        }
        let Result = self.Result(Session, &Run, "StartJob").await;
        assert_eq!(Result["IsError"], false, "{Result}");
        Result["Content"]["JobId"].as_str().unwrap().to_owned()
    }

    /// Waits for a Job until `ready` holds.
    pub(crate) async fn Job(
        &self,
        Session: &str,
        Id: &str,
        Ready: impl Fn(&JobView) -> bool,
        Seconds: u64,
    ) -> JobView {
        let Deadline = tokio::time::Instant::now() + Duration::from_secs(Seconds);
        loop {
            let Job = self.Host.Job(&Owner, Session, Id).await.unwrap();
            if Ready(&Job) {
                return Job;
            }
            assert!(tokio::time::Instant::now() < Deadline, "{Job:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub(crate) async fn Finished(&self, Session: &str, Id: &str, Seconds: u64) -> JobView {
        self.Job(
            Session,
            Id,
            |Job| {
                !matches!(
                    Job.Summary.State,
                    JobState::Queued | JobState::Running | JobState::Waiting
                )
            },
            Seconds,
        )
        .await
    }

    /// Joins a device with what it reports; `programs` are its registered
    /// programs by name, `gpu` the memory of its one GPU.
    pub(crate) async fn Join(
        &self,
        Name: &str,
        Programs: &[&str],
        Gpu: Option<u64>,
        ShellAccess: bool,
    ) -> DeviceView {
        let Capabilities = Capabilities(Programs, Gpu, ShellAccess, "1");
        self.Host
            .JoinDevice(
                &Owner,
                &DeviceJoin {
                    Name: Name.into(),
                    Platform: DevicePlatform::Linux,
                    Rejoin: None,
                    Capabilities: Some(Capabilities),
                },
            )
            .await
            .unwrap()
            .Device
    }

    /// Allows the registered programs of a device by name.
    pub(crate) async fn Allow(&self, Device: &DeviceView, Programs: &[&str]) -> DeviceView {
        let Allowed = Device
            .Programs
            .iter()
            .filter(|Program| Programs.contains(&Program.Name.as_str()))
            .map(|Program| DeviceProgramGrant {
                Name: Program.Name.clone(),
                Sha256: Program.Sha256.clone(),
            })
            .collect();
        self.Host
            .SetDevicePrograms(&Owner, &Device.Id, &DevicePrograms { Allowed })
            .await
            .unwrap()
    }

    pub(crate) async fn Device(&self, Id: &str) -> DeviceView {
        self.Host
            .Devices(&Owner)
            .await
            .unwrap()
            .Items
            .into_iter()
            .find(|View| View.Id == Id)
            .unwrap()
    }

    /// Waits until the Host sees the device offline.
    pub(crate) async fn Offline(&self, Id: &str) {
        let Deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while self.Device(Id).await.Online {
            assert!(tokio::time::Instant::now() < Deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Connects a device and answers its calls until it disconnects.
    pub(crate) async fn Connect(&self, View: &DeviceView) -> FakeDevice {
        let State = Arc::new(DeviceState {
            Name: View.Name.clone(),
            Sha: Mutex::new(
                View.Programs
                    .iter()
                    .map(|Program| (Program.Name.clone(), Program.Sha256.clone()))
                    .collect(),
            ),
            ..Default::default()
        });
        let mut Stream = self
            .Host
            .DeviceCalls(&Owner, &View.Id, Some(&View.Name))
            .await
            .unwrap();
        let Host = self.Host.clone();
        let Id = View.Id.clone();
        let Shared = State.clone();
        let Task = tokio::spawn(async move {
            while let Some(Call) = Stream.Next().await {
                Shared.Calls.lock().unwrap().push(Call.clone());
                let (Host, Shared, Id) = (Host.clone(), Shared.clone(), Id.clone());
                tokio::spawn(async move {
                    if let Some(Reply) = Shared.Answer(&Call).await {
                        let _ = Host.ReplyDeviceCall(&Owner, &Id, &Call.Id, Reply).await;
                    }
                });
            }
        });
        FakeDevice {
            Id: View.Id.clone(),
            State,
            Task,
        }
    }

    /// Stops the Host, which may wait for calls no device answers.
    pub(crate) async fn Stop(&self) {
        let _ = tokio::time::timeout(Duration::from_secs(10), self.Host.Stop()).await;
    }
}

pub(crate) fn Sha(Name: &str, Version: &str) -> String {
    ArmillaryServerPorts::Digest(format!("{Name}-{Version}").as_bytes())
}

/// What a device reports: Linux, 8 CPUs, 16 GiB, its programs with digests
/// of `version`, and at most one GPU.
pub(crate) fn Capabilities(
    Programs: &[&str],
    Gpu: Option<u64>,
    ShellAccess: bool,
    Version: &str,
) -> DeviceCapabilities {
    serde_json::from_value(json!({
        "Platform": "Linux",
        "Shell": "/bin/bash",
        "Cpus": 8,
        "MemoryBytes": 16 * Gib,
        "Gpus": Gpu.map(|Memory| vec![json!({"Model":"RTX 5090","MemoryBytes":Memory})]).unwrap_or_default(),
        "Programs": Programs.iter().map(|Name| json!({"Name":Name,"Path":format!("/opt/bin/{Name}"),"Sha256":Sha(Name, Version),"Interpreter":false})).collect::<Vec<_>>(),
        "ShellAccess": ShellAccess,
    }))
    .unwrap()
}

/// The fault code of a result or Job outcome.
pub(crate) fn Code(Content: &Value) -> &str {
    Content["Code"]
        .as_str()
        .unwrap_or_else(|| panic!("No fault code in {Content}"))
}

pub(crate) fn Encode(Text: &str) -> String {
    STANDARD.encode(Text)
}
pub(crate) fn Decode(Data: &str) -> String {
    String::from_utf8(STANDARD.decode(Data).unwrap()).unwrap()
}

/// A shell as the device holds it.
struct FakeShell {
    Program: String,
    Cwd: String,
    Size: Value,
    Output: Vec<u8>,
    Applied: u64,
    State: &'static str,
    ExitCode: Option<u64>,
    /// The answers to inputs and resizes by their keys.
    Keys: BTreeMap<String, Value>,
}
impl FakeShell {
    fn View(&self, Id: &str, After: usize) -> Value {
        let From = After.min(self.Output.len());
        let mut View = json!({
            "Id": Id,
            "State": self.State,
            "Program": self.Program,
            "Cwd": self.Cwd,
            "Size": self.Size,
            "FirstCursor": "0",
            "NextCursor": self.Output.len().to_string(),
            "Data": STANDARD.encode(&self.Output[From..]),
            "Gap": false,
            "Applied": self.Applied,
            "StartedAt": "2026-12-12T00:00:00Z",
        });
        if let Some(Code) = self.ExitCode {
            View["ExitCode"] = json!(Code);
        }
        View
    }
}

#[derive(Default)]
pub(crate) struct DeviceState {
    Name: String,
    /// Every call the device received.
    pub Calls: Mutex<Vec<DeviceCall>>,
    /// The digest each program has in the previews the device writes.
    pub Sha: Mutex<BTreeMap<String, String>>,
    /// Whether remote commands keep running instead of answering.
    pub Hold: AtomicBool,
    /// Ends the remote commands that are held.
    Released: tokio::sync::Notify,
    Shells: Mutex<BTreeMap<String, FakeShell>>,
    /// The fault the next screen step ends with.
    pub Refusal: Mutex<Option<Value>>,
    /// An input method turns typed keys into other text.
    pub Composes: AtomicBool,
}
fn Shown(View: Value) -> Option<DeviceReply> {
    Some(serde_json::from_value(json!({"Shell": View})).unwrap())
}
fn Faulted(Code: &str) -> Option<DeviceReply> {
    Some(serde_json::from_value(json!({"Fault":{"Code":Code,"Message":Code}})).unwrap())
}
impl DeviceState {
    async fn Answer(&self, Call: &DeviceCall) -> Option<DeviceReply> {
        let Tool = Call.Call.clone();
        match Call.Kind {
            DeviceCallKind::Prepare => {
                let Arguments = Tool.unwrap().Arguments;
                let Program = Arguments["Program"].as_str().unwrap().to_owned();
                let Sha = self.Sha.lock().unwrap().get(&Program).cloned()?;
                let Preview = ArmillaryServerPorts::CommandPreview(
                    serde_json::from_value(json!({
                        "ProgramId": Program,
                        "Program": format!("/opt/bin/{Program}"),
                        "ProgramSha256": Sha,
                        "Arguments": Arguments["Arguments"],
                        "WorkspaceId": self.Name,
                        "Cwd": "/home/operator",
                        "DirectoryFingerprint": ArmillaryServerPorts::Digest(b"directory"),
                        "ExecutorDigest": ArmillaryServerPorts::Digest(b"executor"),
                        "Isolation": "None",
                        "Network": "Host",
                        "Environment": {},
                        "TimeoutSeconds": 60,
                        "OutputLimitBytes": 4096,
                    }))
                    .unwrap(),
                );
                Some(DeviceReply {
                    Preview: Some(Preview),
                    Result: None,
                    Fault: None,
                    Context: None,
                    Running: None,
                    Transfer: None,
                    Shell: None,
                    Shells: None,
                })
            }
            DeviceCallKind::Run => {
                let Released = self.Released.notified();
                if self.Hold.load(Ordering::SeqCst) {
                    Released.await;
                }
                Some(
                serde_json::from_value(json!({"Result":{"CallId":Tool.unwrap().Id,"Name":"RemoteCommand","Content":{"ExitCode":0,"Stdout":format!("ran on {}", self.Name)},"IsError":false,"Artifacts":[]}}))
                .unwrap(),
                )
            }
            DeviceCallKind::Observe => Some(
                serde_json::from_value(json!({"Running": self.Hold.load(Ordering::SeqCst)}))
                    .unwrap(),
            ),
            DeviceCallKind::Shell => {
                let Arguments = Tool.unwrap().Arguments;
                self.Shell(
                    Arguments["Shell"].as_str().unwrap(),
                    &Arguments["Operation"],
                )
                .await
            }
            DeviceCallKind::Screen => {
                let Tool = Tool.unwrap();
                let Operates = Tool.Name == "ScreenOperation";
                if Operates && let Some(Fault) = self.Refusal.lock().unwrap().take() {
                    return Some(serde_json::from_value(json!({ "Fault": Fault })).unwrap());
                }
                let Id = ArmillaryServerPorts::Id;
                let Picture = json!({
                    "Frame":{"ObservationId":Id(),"Number":1,"Space":"FramePixels","Width":64,"Height":32},
                    "GeometryId":Id(),"Changed":true,"Stable":true,
                    "Jpeg":STANDARD.encode(include_bytes!("Screen.jpg"))
                });
                let Content = if Tool.Name == "ScreenClipboard" {
                    let Always = Tool.Arguments.get("WhenComposing").is_none();
                    if Always || self.Composes.load(Ordering::SeqCst) {
                        json!({"Paste":"Ctrl+V"})
                    } else {
                        json!({})
                    }
                } else if Tool.Name == "ScreenSound" {
                    // A quiet tone: half of the samples at a quarter of full scale.
                    let Bytes = Tool.Arguments["Seconds"].as_u64().unwrap() as usize * 192_000;
                    let Pcm: Vec<u8> = [0, 0, 0, 32].into_iter().cycle().take(Bytes).collect();
                    let Recording = Tool.Arguments["Recording"].as_str();
                    let Recording = Recording.map_or_else(Id, str::to_owned);
                    json!({"Recording":Recording,"Pcm":STANDARD.encode(Pcm)})
                } else if Tool.Name == "ScreenInventory" {
                    OwnDesktop()
                } else if Operates {
                    json!({"Delivered":true,"Picture":Picture})
                } else {
                    Picture
                };
                let Result = json!({"CallId":Tool.Id,"Name":Tool.Name,"Content":Content,"IsError":false,"Artifacts":[]});
                Some(serde_json::from_value(json!({ "Result": Result })).unwrap())
            }
            _ => None,
        }
    }

    async fn Shell(&self, Id: &str, Operation: &Value) -> Option<DeviceReply> {
        let Kind = Operation["Kind"].as_str().unwrap();
        if Kind == "List" {
            let Items: Vec<Value> = self
                .Shells
                .lock()
                .unwrap()
                .iter()
                .map(|(Id, Shell)| Shell.View(Id, Shell.Output.len()))
                .collect();
            return Some(serde_json::from_value(json!({"Shells":{"Items":Items}})).unwrap());
        }
        if Kind == "Open" {
            let Shell = FakeShell {
                Program: Operation["Program"]
                    .as_str()
                    .unwrap_or("/bin/bash")
                    .to_owned(),
                Cwd: Operation["Cwd"]
                    .as_str()
                    .unwrap_or("/home/operator")
                    .to_owned(),
                Size: Operation["Size"].clone(),
                Output: b"\x1b[1mready\x1b[0m\r\n$ ".to_vec(),
                Applied: 0,
                State: "Running",
                ExitCode: None,
                Keys: BTreeMap::new(),
            };
            let View = Shell.View(Id, 0);
            self.Shells.lock().unwrap().insert(Id.into(), Shell);
            return Shown(View);
        }
        if Kind == "Read" {
            let After: usize = Operation["After"].as_str().unwrap().parse().unwrap();
            let Wait = Duration::from_millis(Operation["WaitMilliseconds"].as_u64().unwrap());
            let Deadline = tokio::time::Instant::now() + Wait;
            loop {
                {
                    let Shells = self.Shells.lock().unwrap();
                    let Some(Shell) = Shells.get(Id) else {
                        return Faulted("Shell.NotFound");
                    };
                    if Shell.Output.len() > After
                        || Shell.State != "Running"
                        || tokio::time::Instant::now() >= Deadline
                    {
                        return Shown(Shell.View(Id, After));
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        let mut Shells = self.Shells.lock().unwrap();
        let Some(Shell) = Shells.get_mut(Id) else {
            return Faulted("Shell.NotFound");
        };
        match Kind {
            "Stop" => {
                if Shell.State == "Running" {
                    Shell.State = "Cancelled";
                }
                Shown(Shell.View(Id, Shell.Output.len()))
            }
            "Input" | "Resize" => {
                let Key = Operation["Key"].as_str().unwrap().to_owned();
                if let Some(View) = Shell.Keys.get(&Key) {
                    return Shown(View.clone());
                }
                if Kind == "Input" {
                    let Text = Decode(Operation["Data"].as_str().unwrap());
                    Shell.Output.extend(Text.replace('\n', "\r\n").as_bytes());
                    if Text.trim() == "exit" {
                        Shell.State = "Exited";
                        Shell.ExitCode = Some(0);
                    }
                } else {
                    Shell.Size = Operation["Size"].clone();
                }
                Shell.Applied += 1;
                let View = Shell.View(Id, Shell.Output.len());
                Shell.Keys.insert(Key, View.clone());
                Shown(View)
            }
            _ => Faulted("Request.Invalid"),
        }
    }

    /// Lets the held remote commands finish.
    pub(crate) fn Release(&self) {
        self.Hold.store(false, Ordering::SeqCst);
        self.Released.notify_waiters();
    }

    /// The device restarted: its shells are gone.
    pub(crate) fn Restart(&self) {
        self.Shells.lock().unwrap().clear();
    }

    /// The shell operations of `kind` the device received, with their shell.
    pub(crate) fn Operations(&self, Kind: &str) -> Vec<(String, Value)> {
        self.Calls
            .lock()
            .unwrap()
            .iter()
            .filter(|Call| Call.Kind == DeviceCallKind::Shell)
            .filter_map(|Call| Call.Call.as_ref())
            .filter(|Tool| Tool.Arguments["Operation"]["Kind"] == Kind)
            .map(|Tool| {
                (
                    Tool.Arguments["Shell"].as_str().unwrap().to_owned(),
                    Tool.Arguments["Operation"].clone(),
                )
            })
            .collect()
    }

    /// The calls of `kind` the device received.
    pub(crate) fn Received(&self, Kind: DeviceCallKind) -> Vec<DeviceCall> {
        self.Calls
            .lock()
            .unwrap()
            .iter()
            .filter(|Call| Call.Kind == Kind)
            .cloned()
            .collect()
    }

    pub(crate) fn Applied(&self, Shell: &str) -> u64 {
        self.Shells.lock().unwrap()[Shell].Applied
    }
}

/// A connected device; dropping it or `disconnect` ends its stream.
pub(crate) struct FakeDevice {
    pub Id: String,
    pub State: Arc<DeviceState>,
    Task: tokio::task::JoinHandle<()>,
}
impl FakeDevice {
    pub(crate) fn Disconnect(&self) {
        self.Task.abort();
    }
}
impl Drop for FakeDevice {
    fn drop(&mut self) {
        self.Task.abort();
    }
}

/// The second of two equal screens side by side, and the input of their system.
fn OwnDesktop() -> Value {
    let Item = |Role: &str, Driver: &str, Able: Value| {
        json!({"Role":Role,"Driver":Driver,"Endpoint":"one","Title":Driver,
            "Capabilities":Able,"Parameters":[]})
    };
    json!({"Items":[
        Item("Source", "Desktop", json!([{"Name":"DesktopArea","Value":"500000,0,500000,1000000"}])),
        Item("Input", "ReadOnly", json!([])),
        Item("Input", "System", json!([{"Name":"AbsoluteRange","Value":"65535"},
            {"Name":"SystemDesktop","Value":"true"},{"Name":"UnicodeText","Value":"true"}])),
    ]})
}
