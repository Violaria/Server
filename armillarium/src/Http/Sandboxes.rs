use super::*;
use ArmillaryProtocol::{
    LimitSandboxLeaseSeconds, SandboxAction, SandboxBranchCreate, SandboxControl, SandboxControls,
    SandboxExportRequest, SandboxMode, SandboxOperation, SandboxRequest, SandboxRevision,
    SandboxSelection, SandboxSessionCreate,
};
use ArmillaryServerCore::{Caller, SandboxController};
use ArmillaryServerPorts::Sandboxes::Unconfirmed;

fn Selection(Value: SandboxSelection) -> Result<SandboxSelection> {
    let Now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| Unconfirmed())?
        .as_secs();
    match (&Value.Mode, Value.ExpiresAtUnixSeconds) {
        (SandboxMode::Exclusive, Some(End))
            if Now < End && End - Now <= LimitSandboxLeaseSeconds =>
        {
            Ok(Value)
        }
        (SandboxMode::Resident, None) => Ok(Value),
        _ => Err(Unconfirmed()),
    }
}
pub(crate) async fn CreateSandboxSession(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<ArmillaryProtocol::SessionView> {
    let Input: SandboxSessionCreate = Parse(Body, "SandboxSessionCreate")?;
    Ok(Json(
        Service
            .Host
            .CreateSandboxSession(&Caller, Input.Request, Selection(Input.Selection)?)
            .await?,
    ))
}
pub(crate) async fn CreateSandboxBranch(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<ArmillaryProtocol::SessionBranchReceipt> {
    let Input: SandboxBranchCreate = Parse(Body, "SandboxBranchCreate")?;
    Ok(Json(
        Service
            .Host
            .CreateSandboxBranch(
                &Caller,
                &Session,
                IdempotencyKey(&Headers)?,
                Input.Request,
                Selection(Input.Selection)?,
            )
            .await?,
    ))
}

pub(crate) async fn ListSandboxControls(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<SandboxControls> {
    Ok(Json(Service.Host.ListSandboxControls(&Caller).await?))
}
fn Controller(Service: &Service, Id: &str, Generation: u64) -> Result<SandboxController> {
    let Controller = Service.Host.SandboxControlFor(Id)?;
    if Controller.Target().Identity.Generation != Generation {
        return Err(Unconfirmed());
    }
    Ok(Controller)
}
pub(crate) async fn RequestSandboxOperation(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> Api<SandboxOperation> {
    let Input: SandboxRequest = Parse(Body, "SandboxRequest")?;
    let Controller = Controller(&Service, &Id, Input.Generation)?;
    if !Controller
        .Status(&Caller)
        .await?
        .Actions
        .contains(&Input.Action)
    {
        return Err(Unconfirmed().into());
    }
    Ok(Json(Controller.Request(&Caller, Input.Action).await?))
}
pub(crate) async fn CancelSandboxOperation(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> Api<SandboxControl> {
    let Op: SandboxOperation = Parse(Body, "SandboxOperation")?;
    let Controller = Controller(&Service, &Id, Op.ExpectedGeneration)?;
    Controller.Pending(&Caller, &Op).await?;
    Controller.Cancel(&Caller, &Op.Id).await?;
    Ok(Json(Controller.Status(&Caller).await?))
}
pub(crate) async fn ApproveSandboxOperation(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> Api<SandboxControl> {
    let Op: SandboxOperation = Parse(Body, "SandboxOperation")?;
    let Controller = Controller(&Service, &Id, Op.ExpectedGeneration)?;
    Controller.Pending(&Caller, &Op).await?;
    let Intent = Controller.ApproveCurrent(&Caller, Op).await?;
    if Intent.Operation.Action == SandboxAction::Start {
        #[cfg(target_os = "linux")]
        Service.ListenForGuest(Controller.Target(), &Intent).await?;
        #[cfg(not(target_os = "linux"))]
        return Err(Unconfirmed().into());
    }
    let Receipt = Controller.Dispatch(&Caller, &Intent).await?;
    if Receipt.Outcome != "Succeeded" {
        return Err(Fault::New(
            "Sandbox.Unavailable",
            "Inspect the recorded outcome before continuing",
        )
        .into());
    }
    if let Some(Plan) = Intent.Retirement {
        Service.AnnounceRevocation();
        return Ok(Json(SandboxControl {
            Id,
            Generation: Plan
                .Replacement
                .as_ref()
                .map_or(Intent.Operation.ExpectedGeneration, |G| G.Generation),
            Mode: Controller.Mode(),
            State: if Intent.Operation.Action == SandboxAction::Reset {
                ArmillaryProtocol::SandboxState::Stopped
            } else {
                ArmillaryProtocol::SandboxState::Destroyed
            },
            Online: false,
            ProbeAllowed: false,
            Pending: None,
            Actions: Vec::new(),
            Discard: Plan.Discard,
            Saved: Plan.Saved,
        }));
    }
    Ok(Json(Controller.Status(&Caller).await?))
}
pub(crate) async fn ReconcileSandbox(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> Api<SandboxControl> {
    let Input: SandboxRevision = Parse(Body, "SandboxRevision")?;
    let Controller = Controller(&Service, &Id, Input.Generation)?;
    Controller.Status(&Caller).await?;
    Controller.Reconcile().await?;
    Ok(Json(Controller.Status(&Caller).await?))
}
pub(crate) async fn ExportSandboxFile(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> Api<ArmillaryProtocol::ArtifactRef> {
    let Input: SandboxExportRequest = Parse(Body, "SandboxExportRequest")?;
    Ok(Json(
        Controller(&Service, &Id, Input.Generation)?
            .Export(&Caller, Input)
            .await?,
    ))
}
