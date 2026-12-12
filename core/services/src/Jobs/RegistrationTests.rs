use super::*;
use ArmillaryServerPorts::{JobContext, JobExecutorSpec};

struct Adapter {
    Name: &'static str,
    Class: ExecutionClass,
    Device: Option<DeviceOperation>,
    Direct: bool,
}

impl WorkflowPlanner for Adapter {
    fn Plan(&self, _: &SessionSnapshot, _: &Value) -> Result<JobPlan> {
        unreachable!("registration does not plan a Job")
    }
}

#[async_trait]
impl JobExecutor for Adapter {
    fn RegisteredClass(&self) -> ExecutionClass {
        self.Class
    }
    fn DeviceOperation(&self) -> Option<DeviceOperation> {
        self.Device
    }
    fn WorkflowPlanner(&self) -> Option<&dyn WorkflowPlanner> {
        self.Direct.then_some(self)
    }
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: self.Name.into(),
            ImplementationDigest: Digest(self.Name.as_bytes()),
            InputSchema: json!({"type":"object"}),
        }
    }
    async fn Prepare(&self, _: &SessionContext, _: &Value) -> Result<JobPlan> {
        unreachable!("registration does not prepare a Job")
    }
    async fn Execute(
        &self,
        _: &JobContext,
        _: &JobPlan,
        _: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        unreachable!("registration does not start a Job")
    }
}

fn Config() -> JobConfig {
    serde_json::from_value(json!({
        "MaxConcurrent":1,"MaxActivePerSession":4,
        "Descriptions":{"StartJob":"start","GetJob":"get","CancelJob":"cancel"},
        "WorkflowDescription":"flow","DeviceDescription":"device",
        "TransferDescription":"transfer","ListDevicesDescription":"list"
    }))
    .unwrap()
}

fn Task(Name: &'static str) -> Adapter {
    Adapter {
        Name,
        Class: ExecutionClass::Task,
        Device: None,
        Direct: false,
    }
}

fn Planner(Name: &'static str) -> Arc<Adapter> {
    Arc::new(Adapter {
        Class: ExecutionClass::Workflow,
        Direct: true,
        ..Task(Name)
    })
}

#[tokio::test]
async fn OnlyRegisteredAttributesSelectWorkflowAndDeviceTools() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(Root.path()).await.unwrap();
    let Plain = JobManager::New(
        Store.clone(),
        Config(),
        vec![
            Arc::new(Task("Escapement")),
            Arc::new(Task("RemoteCommand")),
        ],
    )
    .unwrap();
    assert!(WorkflowExecutor(Some(&Plain)).is_err());
    let Tools = Plain.Specifications(None);
    assert!(!Tools.iter().any(|Tool| Tool.Name == ListDevices));
    assert_eq!(
        Tools
            .iter()
            .find(|Tool| Tool.Name == "StartJob")
            .unwrap()
            .Description,
        "start"
    );

    let Registered = JobManager::New(
        Store,
        Config(),
        vec![
            Planner("otherFlow"),
            Arc::new(Adapter {
                Device: Some(DeviceOperation::Command),
                ..Task("otherCommand")
            }),
            Arc::new(Adapter {
                Device: Some(DeviceOperation::Transfer),
                ..Task("otherTransfer")
            }),
        ],
    )
    .unwrap();
    assert_eq!(WorkflowExecutor(Some(&Registered)).unwrap().0, "otherFlow");
    let Tools = Registered.Specifications(None);
    assert!(Tools.iter().any(|Tool| Tool.Name == ListDevices));
    assert_eq!(
        Tools
            .iter()
            .find(|Tool| Tool.Name == "StartJob")
            .unwrap()
            .Description,
        "start\n\ndevice\n\nflow\n\ntransfer"
    );
}

#[tokio::test]
async fn ConflictingWorkflowRegistrationsFailBeforeAdmission() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(Root.path()).await.unwrap();
    let Duplicate = JobManager::New(
        Store.clone(),
        Config(),
        vec![Planner("one"), Planner("two")],
    );
    assert!(matches!(Duplicate, Err(Error) if Error.Code == "Job.ExecutorDuplicate"));
    let WrongClass = JobManager::New(
        Store,
        Config(),
        vec![Arc::new(Adapter {
            Direct: true,
            ..Task("task")
        })],
    );
    assert!(matches!(WrongClass, Err(Error) if Error.Code == "Job.Executor"));
}
