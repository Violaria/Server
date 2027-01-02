//! The route table. `HttpRoutes` decides which paths and methods exist; this
//! module decides only which handler serves each operation, and a router
//! exists only when the two name exactly the same operations.
use super::*;
use axum::handler::Handler;
use axum::routing::{MethodFilter, MethodRouter, on};
use tower_http::compression::{
    CompressionLayer,
    predicate::{Predicate, SizeAbove},
};

/// Serves one operation under the method its route declares.
type Bind = Box<dyn Fn(MethodFilter) -> MethodRouter<Arc<Service>>>;
pub(crate) struct Operation {
    Name: String,
    Bind: Bind,
}
/// The entry of `MemoryOperations` or `GatewayOperations` a route serves,
/// attached to the request by that route.
#[derive(Clone)]
pub(crate) struct FamilyOperation(pub(crate) &'static str);

fn RouteFault(Message: String) -> Fault {
    Fault::New("Server.Routes", Message)
}
fn Operation<H, T>(Name: &str, Handler: H) -> Operation
where
    H: Handler<T, Arc<Service>>,
    T: 'static,
{
    Operation {
        Name: Name.into(),
        Bind: Box::new(move |Filter| on(Filter, Handler.clone())),
    }
}
fn OperationWithLimit<H, T>(Name: &str, Handler: H, Bytes: u64) -> Operation
where
    H: Handler<T, Arc<Service>>,
    T: 'static,
{
    Operation {
        Name: Name.into(),
        Bind: Box::new(move |Filter| {
            on(Filter, Handler.clone())
                .layer::<_, Infallible>(DefaultBodyLimit::max(Bytes as usize))
        }),
    }
}

/// One operation per entry of `family`, under the name the entry declares.
fn FamilyOperations<H, T>(
    Family: &'static [(&'static str, &'static str, &'static str, &'static str)],
    Handler: H,
    BodyLimit: u64,
) -> Vec<Operation>
where
    H: Handler<T, Arc<Service>>,
    T: 'static,
{
    Family
        .iter()
        .map(|(Path, _, _, Name)| {
            let Handler = Handler.clone();
            Operation {
                Name: (*Name).into(),
                Bind: Box::new(move |Filter| {
                    let Limit = DefaultBodyLimit::max(BodyLimit as usize);
                    on(Filter, Handler.clone())
                        .layer::<_, Infallible>(Extension(FamilyOperation(Path)))
                        .layer::<_, Infallible>(Limit)
                }),
            }
        })
        .collect()
}
/// Every handler of the service under the name of the operation it serves.
pub(crate) fn Operations() -> Vec<Operation> {
    let mut Operations = vec![
        Operation("Discover", Discover),
        Operation("Health", Health),
        Operation("ListWorkspaces", ListWorkspaces),
        Operation("ToolDefinitions", ToolDefinitions),
        Operation("ListServices", ListServices),
        Operation("ListDrivers", ListDrivers),
        Operation("ListWorkflowNodes", ListWorkflowNodes),
        Operation("CheckWorkflow", CheckWorkflow),
        Operation("PreviewPrompt", PreviewPrompt),
        Operation("ListPromptDocuments", ListPromptDocuments),
        Operation("CurrentIdentity", CurrentIdentity),
        Operation("BrowserLogin", BrowserLogin),
        Operation("BrowserLogout", BrowserLogout),
        Operation("PasswordLogin", PasswordLogin),
        Operation("ListSessions", ListSessions),
        Operation("CreateSession", CreateSession),
        Operation("SessionSnapshot", SessionSnapshot),
        Operation("SessionHistory", SessionHistory),
        Operation("CreateSessionBranch", CreateSessionBranch),
        Operation("ObserveWorkspaceLanguage", ObserveWorkspaceLanguage),
        Operation("SessionCapabilities", SessionCapabilities),
        Operation("SessionSettings", SessionSettings),
        Operation("PublishSessionSettings", PublishSessionSettings),
        Operation("SetApprovalMode", SetApprovalMode),
        Operation("SetSessionMessages", SetSessionMessages),
        Operation("SessionEvents", SessionEvents),
        Operation("PauseSession", PauseSession),
        Operation("ResumeSession", ResumeSession),
        Operation("CloseSession", CloseSession),
        Operation("ArchiveSession", ArchiveSession),
        Operation("RestoreSession", RestoreSession),
        Operation("LabelSession", LabelSession),
        Operation("MoveSession", MoveSession),
        Operation("DeleteSession", DeleteSession),
        Operation("CreateRun", CreateRun),
        Operation("GetRun", GetRun),
        Operation("PreviewWorkflowSubmission", PreviewWorkflowSubmission),
        Operation("GetRunEffect", GetRunEffect),
        Operation("CancelRun", CancelRun),
        Operation("StepRun", StepRun),
        Operation("FinishRun", FinishRun),
        Operation("RunSnapshot", RunSnapshot),
        Operation("ReconcileRun", ReconcileRun),
        Operation("ResolveRun", ResolveRun),
        Operation("DecideApproval", DecideApproval),
        Operation("ListConfig", ListConfig),
        Operation("PublishConfig", PublishConfig),
        Operation("GetConfig", GetConfig),
        Operation("DeleteConfig", DeleteConfig),
        Operation("RenameRecipe", RenameRecipe),
        Operation("ProbeInstance", ProbeInstance),
        Operation("GetArtifact", GetArtifact),
        OperationWithLimit("ImportTensor", ImportTensor, LimitArtifactBytes),
        Operation("TrialCapability", TrialCapability),
        Operation("OpenVoice", OpenVoice),
        Operation("ListSessionMedia", ListSessionMedia),
        OperationWithLimit(
            "ImportSessionAttachment",
            ImportSessionAttachment,
            LimitMediaAttachmentBytes,
        ),
        Operation("ListWorktrees", ListWorktrees),
        Operation("RemoveWorktree", RemoveWorktree),
        Operation("ListJobs", ListJobs),
        Operation("GetJob", GetJob),
        Operation("EnqueueJobNotice", EnqueueJobNotice),
        Operation("JobOutput", JobOutput),
        Operation("ObserveJob", ObserveJob),
        Operation("InteractJob", InteractJob),
        Operation("CancelJob", CancelJob),
        Operation("ReconcileJob", ReconcileJob),
        Operation("ResumeWorkflow", ResumeWorkflow),
        Operation("WorkflowActivities", WorkflowActivities),
        Operation("ReconcileWorkflowActivity", ReconcileWorkflowActivity),
        Operation("SignalWorkflow", SignalWorkflow),
        Operation("ListTriggers", ListTriggers),
        Operation("PublishTrigger", PublishTrigger),
        Operation("PreviewTrigger", PreviewTrigger),
        Operation("GetTrigger", GetTrigger),
        Operation("SetTriggerState", SetTriggerState),
        Operation("DeliverTriggerEvent", DeliverTriggerEvent),
        Operation("TriggerHistory", TriggerHistory),
        Operation("TriggerFire", TriggerFire),
        Operation("DecideTriggerFire", DecideTriggerFire),
        Operation("StageSettings", StageSettings),
        Operation("PublishStageSettings", PublishStageSettings),
        Operation("ScreenTime", ScreenTime),
        Operation("PublishScreenTime", PublishScreenTime),
        Operation("ClearScreenPictures", ClearScreenPictures),
        Operation("EndDeviceWork", EndDeviceWork),
        Operation("CompactionSettings", CompactionSettings),
        Operation("PublishCompactionSettings", PublishCompactionSettings),
        Operation("ListSessionInputs", ListSessionInputs),
        Operation("EnqueueSessionInput", EnqueueSessionInput),
        Operation("GetSessionInput", GetSessionInput),
        Operation("WithdrawSessionInput", WithdrawSessionInput),
        Operation("ListSessionCrons", ListSessionCrons),
        Operation("CreateSessionCron", CreateSessionCron),
        Operation("GetSessionCron", GetSessionCron),
        Operation("DeleteSessionCron", DeleteSessionCron),
        Operation("DecideSessionCron", DecideSessionCron),
        Operation("SessionCronHistory", SessionCronHistory),
        Operation("ListAgents", ListAgents),
        Operation("StartAgent", StartAgent),
        Operation("AcceptedAgent", AcceptedAgent),
        Operation("GetAgent", GetAgent),
        Operation("AgentExecutions", AgentExecutions),
        Operation("ContinueAgent", ContinueAgent),
        Operation("AgentInbox", AgentInbox),
        Operation("SendAgentMessage", SendAgentMessage),
        Operation("AcceptedAgentMessage", AcceptedAgentMessage),
        Operation("StopAgent", StopAgent),
        Operation("GetAgentExecution", GetAgentExecution),
        Operation("RecoverAgent", RecoverAgent),
        Operation("AgentActivities", AgentActivities),
        Operation("AgentTranscript", AgentTranscript),
        Operation("ReconcileAgent", ReconcileAgent),
        Operation("GetAgentApproval", GetAgentApproval),
        Operation("DecideAgentApproval", DecideAgentApproval),
        Operation("ListMcpConnections", ListMcpConnections),
        Operation("ProbeMcpConnection", ProbeMcpConnection),
        Operation("ListHooks", ListHooks),
        Operation("ListPermissionRules", ListPermissionRules),
        Operation("CreatePermissionRule", CreatePermissionRule),
        Operation("DeletePermissionRule", DeletePermissionRule),
        Operation("ResearchCapabilities", ResearchCapabilities),
        Operation("CollectResearchPage", CollectResearchPage),
        Operation("ModelSelections", ModelSelections),
        Operation("ModelSelection", ModelSelection),
        Operation("ChooseModelCandidate", ChooseModelCandidate),
        Operation("RecoverRunCandidates", RecoverRunCandidates),
        Operation("ListAttention", ListAttention),
        Operation("AttentionEvents", AttentionEvents),
        Operation("MarkSessionSeen", MarkSessionSeen),
        Operation("ListModels", ListModels),
        Operation("GetModel", GetModel),
        OperationWithLimit(
            "CreateModelCall",
            CreateModelCall,
            LimitRequestBytes + (2 * LimitMediaAttachmentBytes).div_ceil(3) * 4,
        ),
        Operation("PreviewModelCall", PreviewModelCall),
        Operation("ListModelCalls", ListModelCalls),
        Operation("GetModelCall", GetModelCall),
        Operation("ModelCallEvents", ModelCallEvents),
        Operation("CancelModelCall", CancelModelCall),
        Operation("ListRecipes", ListRecipes),
        Operation("GetRecipe", GetRecipe),
        Operation("GetRecipeAvatar", GetRecipeAvatar),
        Operation("CreateRecipeRun", CreateRecipeRun),
        Operation("ListPrincipals", ListPrincipals),
        Operation("CreatePrincipal", CreatePrincipal),
        Operation("GetPrincipal", GetPrincipal),
        Operation("SetPrincipalAccess", SetPrincipalAccess),
        Operation("DisablePrincipal", DisablePrincipal),
        Operation("EnablePrincipal", EnablePrincipal),
        Operation("ListKeys", ListKeys),
        Operation("CreateKey", CreateKey),
        Operation("GetKey", GetKey),
        Operation("RevokeKey", RevokeKey),
    ];
    Operations.extend(DeviceOperations());
    Operations.extend(FamilyOperations(
        MemoryOperations,
        MemoryOperation,
        LimitMemoryRequestBytes,
    ));
    Operations.extend(FamilyOperations(
        GatewayOperations,
        GatewayOperation,
        LimitRequestBytes,
    ));
    Operations
}
/// The handlers of devices, sandboxes, phones, folders and transfers.
fn DeviceOperations() -> Vec<Operation> {
    vec![
        Operation("ListDevices", ListDevices),
        Operation("ListSandboxes", ListSandboxes),
        Operation("ListSandboxControls", ListSandboxControls),
        Operation("RequestSandboxOperation", RequestSandboxOperation),
        Operation("ApproveSandboxOperation", ApproveSandboxOperation),
        Operation("CancelSandboxOperation", CancelSandboxOperation),
        Operation("ReconcileSandbox", ReconcileSandbox),
        Operation("ExportSandboxFile", ExportSandboxFile),
        Operation("CreateSandboxSession", CreateSandboxSession),
        Operation("CreateSandboxBranch", CreateSandboxBranch),
        Operation("ListDeviceConnections", ListDeviceConnections),
        Operation("JoinDevice", JoinDevice),
        Operation("IssueDevicePairing", IssueDevicePairing),
        Operation("RevokeDevicePairing", RevokeDevicePairing),
        Operation("RenewDeviceLease", RenewDeviceLease),
        Operation("RevokeDevice", RevokeDevice),
        Operation("PhoneHandoff", PhoneHandoff),
        Operation("ListPhoneResources", ListPhoneResources),
        Operation("GetPhoneResource", GetPhoneResource),
        Operation("ReadPhoneScreen", ReadPhoneScreen),
        Operation("ClaimPhone", ClaimPhone),
        Operation("ScanPhones", ScanPhones),
        Operation("ListScreenTargets", ListScreenTargets),
        Operation("DiscoverScreens", DiscoverScreens),
        Operation("RegisterScreenDevice", RegisterScreenDevice),
        Operation("ForgetScreenDevice", ForgetScreenDevice),
        Operation("AssignScreen", AssignScreen),
        Operation("RemoveScreen", RemoveScreen),
        Operation("AssignScreenInput", AssignScreenInput),
        Operation("RemoveScreenInput", RemoveScreenInput),
        Operation("ReadScreenInput", ReadScreenInput),
        Operation("CalibrateScreens", CalibrateScreens),
        Operation("ControlScreenInput", ControlScreenInput),
        Operation("ReadScreenFrame", ReadScreenFrame),
        Operation("ScanScreens", ScanScreens),
        Operation("ConfigureScreen", ConfigureScreen),
        Operation("RegisterPhone", RegisterPhone),
        Operation("RebindPhone", RebindPhone),
        Operation("RetirePhone", RetirePhone),
        Operation("ControlPhone", ControlPhone),
        Operation("SetDevicePrograms", SetDevicePrograms),
        Operation("UpdateDevice", UpdateDevice),
        Operation("OpenShell", OpenShell),
        Operation("ListShells", ListShells),
        Operation("OperateShell", OperateShell),
        Operation("DeleteDevice", DeleteDevice),
        Operation("OpenFolder", OpenFolder),
        Operation("UnmountFolder", UnmountFolder),
        Operation("MountFolder", MountFolder),
        Operation("NameFolder", NameFolder),
        Operation("SetFolderMode", SetFolderMode),
        Operation("DeviceCalls", DeviceCalls),
        OperationWithLimit("ReplyDeviceCall", ReplyDeviceCall, ReplyBytes),
        Operation("ListTransfers", ListTransfers),
        Operation("GetTransfer", GetTransfer),
        Operation("TransferProgress", TransferProgress),
        Operation("ReportTransfer", ReportTransfer),
        OperationWithLimit("UploadTransferChunk", UploadTransferChunk, ChunkBytes),
        Operation("DownloadTransferChunk", DownloadTransferChunk),
        Operation("BridgeTransfer", BridgeTransfer),
        Operation("AcknowledgeTransferChunk", AcknowledgeTransferChunk),
    ]
}
/// The router of `routes`, each served by the operation of its name. Fails
/// when a route has no operation or an operation has no route.
pub(crate) fn ApiRouter(
    Routes: &[Route],
    Operations: Vec<Operation>,
) -> Result<Router<Arc<Service>>> {
    let mut Binds = BTreeMap::new();
    for Operation in Operations {
        if Binds.contains_key(&Operation.Name) {
            return Err(RouteFault(format!(
                "Operation {} has two handlers",
                Operation.Name
            )));
        }
        Binds.insert(Operation.Name, Operation.Bind);
    }
    let mut Unrouted: std::collections::BTreeSet<&str> = Binds.keys().map(String::as_str).collect();
    let mut Router = Router::new();
    for Route in Routes {
        let Bind = Binds
            .get(Route.Operation)
            .ok_or_else(|| RouteFault(format!("Route {} has no handler", Route.Operation)))?;
        let Method = Method::from_bytes(Route.Method.to_ascii_uppercase().as_bytes())
            .map_err(|Error| RouteFault(format!("Route {}: {Error}", Route.Operation)))?;
        let Filter = MethodFilter::try_from(Method)
            .map_err(|Error| RouteFault(format!("Route {}: {Error}", Route.Operation)))?;
        let mut Served = Bind(Filter);
        // Only bulk reads have a fixed JSON response without newly issued credentials.
        // Keep streaming, authentication and mutations outside content encoding.
        if matches!(
            Route.Operation,
            "ListConfig"
                | "ListServices"
                | "ListDrivers"
                | "ListWorkflowNodes"
                | "ListRecipes"
                | "ListSessions"
                | "ListDevices"
                | "GatewayConfigurationsList"
                | "GatewayUsageQuery"
        ) {
            const MinimumBytes: u16 = 1024;
            let Eligible = SizeAbove::new(MinimumBytes).and(
                |Status: StatusCode,
                 _: axum::http::Version,
                 _: &HeaderMap,
                 _: &axum::http::Extensions| { Status.is_success() },
            );
            Served = Served.layer(CompressionLayer::new().compress_when(Eligible));
        }
        if let Some(Scope) = Route.Scope {
            let Scope: Scope = serde_json::from_value(json!(Scope))
                .map_err(|Error| RouteFault(format!("Route {}: {Error}", Route.Operation)))?;
            Served = Served.layer(middleware::from_fn(move |Request, Next| {
                RequireScope(Scope.clone(), Request, Next)
            }));
        }
        Router = Router.route(Route.Path, Served);
        Unrouted.remove(Route.Operation);
    }
    if let Some(Name) = Unrouted.first() {
        return Err(RouteFault(format!("Handler {Name} has no route")));
    }
    Ok(Router.layer(DefaultBodyLimit::max(LimitRequestBytes as usize)))
}

/// Project only the explicitly reviewed device operations. The management
/// router, its authentication layer and its web fallback are never nested.
pub(crate) fn DeviceRouter(Service: &Arc<Service>, Attempts: u64) -> Result<Router> {
    let Operations = Operations();
    let mut Router = Router::new();
    let Rate = PairingRate::New(Attempts);
    for Entry in DeviceRoutes {
        let Route = &Entry.Http;
        let Method = Method::from_bytes(Route.Method.to_ascii_uppercase().as_bytes())
            .map_err(|_| RouteFault("Invalid device method".into()))?;
        let Filter = MethodFilter::try_from(Method)
            .map_err(|_| RouteFault("Invalid device filter".into()))?;
        let Served: MethodRouter<Arc<Service>> = match Entry.Caller {
            DeviceCaller::Hello | DeviceCaller::Carrier => continue,
            DeviceCaller::Pairing if Route.Operation == "JoinDevice" => {
                on(Filter, RedeemPairing).layer(Extension(Rate.clone()))
            }
            DeviceCaller::Member
            | DeviceCaller::Participant
            | DeviceCaller::Source
            | DeviceCaller::Destination
                if Route.Scope == Some("Devices:Connect") =>
            {
                let Selected = Operations
                    .iter()
                    .find(|Op| Op.Name == Route.Operation)
                    .ok_or_else(|| RouteFault("Device operation missing".into()))?;
                (Selected.Bind)(Filter).layer(middleware::from_fn_with_state(
                    Service.clone(),
                    AuthenticateMember,
                ))
            }
            _ => return Err(RouteFault("Unrecognized device policy".into())),
        };
        Router = Router.route(
            Route.Path,
            Served.layer(DefaultBodyLimit::max(Entry.RequestBytes as usize)),
        );
    }
    Ok(Router
        .fallback(NotFound)
        .method_not_allowed_fallback(NotFound)
        .layer(middleware::from_fn(Guard))
        .with_state(Service.clone()))
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn Refusal(Result: Result<Router<Arc<Service>>>) -> Fault {
        match Result {
            Ok(_) => Fault::New("Fixture.Accepted", "Router was built"),
            Err(Fault) => Fault,
        }
    }
    #[test]
    fn EveryProtocolRouteHasExactlyOneHandler() {
        assert!(ApiRouter(HttpRoutes, Operations()).is_ok());
        assert_eq!(Operations().len(), HttpRoutes.len());
    }
    #[test]
    fn RouteWithoutHandlerFailsConstruction() {
        let mut Table = Operations();
        Table.retain(|Operation| Operation.Name != "GetRun");
        let Fault = Refusal(ApiRouter(HttpRoutes, Table));
        assert_eq!(Fault.Code, "Server.Routes");
        assert_eq!(Fault.Message, "Route GetRun has no handler");
    }
    #[test]
    fn HandlerWithoutRouteFailsConstruction() {
        let mut Table = Operations();
        Table.push(Operation("AbsentOperation", NotFound));
        let Fault = Refusal(ApiRouter(HttpRoutes, Table));
        assert_eq!(Fault.Code, "Server.Routes");
        assert_eq!(Fault.Message, "Handler AbsentOperation has no route");
        // The same holds when the registry stops naming a served operation.
        let Fault = Refusal(ApiRouter(&HttpRoutes[1..], Operations()));
        assert_eq!(
            Fault.Message,
            format!("Handler {} has no route", HttpRoutes[0].Operation)
        );
    }
    #[test]
    fn HandlerRegisteredTwiceFailsConstruction() {
        let mut Table = Operations();
        Table.push(Operation("GetRun", NotFound));
        let Fault = Refusal(ApiRouter(HttpRoutes, Table));
        assert_eq!(Fault.Message, "Operation GetRun has two handlers");
    }
    #[test]
    fn FamilyOperationsNameEveryRegistryEntryOnce() {
        for (Family, Limit) in [
            (MemoryOperations, LimitMemoryRequestBytes),
            (GatewayOperations, LimitRequestBytes),
        ] {
            let Served = FamilyOperations(Family, NotFound, Limit);
            assert_eq!(Served.len(), Family.len());
            for (Operation, (Path, _, _, Name)) in Served.iter().zip(Family) {
                let Route = HttpRoutes
                    .iter()
                    .find(|Route| Route.Operation == Operation.Name)
                    .unwrap();
                assert_eq!(Operation.Name, *Name);
                assert!(Route.Path.starts_with(ApiPrefix) && Route.Path.ends_with(Path));
            }
        }
    }
}
