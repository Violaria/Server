//! Per-run phone control. The node owns exclusion and checks each request
//! against its own registration, connection, deadline and physical lock.
use super::*;
mod Notices;
mod Readouts;
mod Targets;
use crate::MobileChannel::{Outcome, Send};
use ArmillaryServerPorts::{StableJson, ToolAttributePolicy};
pub(crate) use Notices::Changes;
pub(super) use Notices::Interest;
pub use Readouts::PhoneReadoutGrant;

pub(super) fn Action(Name: &str) -> Option<PhoneAction> {
    Some(match Name {
        "PhoneLaunch" => PhoneAction::Launch,
        "PhoneObserve" => PhoneAction::Observe,
        "PhoneScreenshot" => PhoneAction::Screenshot,
        "PhoneTap" => PhoneAction::Tap,
        "PhoneSwipe" => PhoneAction::Swipe,
        "PhoneInput" => PhoneAction::Input,
        "PhoneKey" => PhoneAction::Key,
        "PhoneOpenChat" => PhoneAction::OpenChat,
        "PhoneSendMessage" => PhoneAction::SendMessage,
        "PhoneCheckout" => PhoneAction::Checkout,
        "PhoneBill" => PhoneAction::Bill,
        _ => return None,
    })
}

fn Message(Action: &PhoneAction) -> bool {
    matches!(Action, PhoneAction::OpenChat | PhoneAction::SendMessage)
}

fn Business(Action: &PhoneAction) -> bool {
    Message(Action) || matches!(Action, PhoneAction::Checkout | PhoneAction::Bill)
}

pub(crate) fn VerifiedWrite(Content: &Value) -> bool {
    ValidateDocument("PhoneExecution", Content).is_ok()
        && Content["Verified"] == true
        && Content["Applied"] == true
        && Content.get("Observation").is_none()
        && Content.get("Pixels").is_none()
        && Content.get("Frame").is_none()
        && Content.get("ControlPoint").is_none()
}

// Only a short operator-defined identifier may accompany the opaque reference.
fn SafeAlias(Name: &str) -> bool {
    Name.len() <= 48
        && Name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && Name.bytes().all(|B| B.is_ascii_alphanumeric() || B == b'_')
}

fn ReadOnly(Action: &PhoneAction) -> bool {
    matches!(Action, PhoneAction::Observe | PhoneAction::Screenshot)
}

pub(super) fn Specs(Descriptions: &BTreeMap<String, String>) -> Vec<ToolSpec> {
    static Schema: std::sync::LazyLock<Value> =
        std::sync::LazyLock::new(|| serde_json::from_str(ProtocolSchema).expect("schema"));
    Descriptions
        .iter()
        .map(|(Name, Description)| {
            let Read = Action(Name).as_ref().is_some_and(ReadOnly);
            // Each tool is a stand-alone schema with no protocol root.
            // Inline the two nested types before computing its snapshot digest.
            let Definitions = &Schema["$defs"];
            let mut Input = Definitions[format!("{Name}Input")].clone();
            if let Some(Gesture) = Input["properties"].get_mut("Gesture") {
                let mut Shape = Definitions["PhoneGesture"].clone();
                Shape["description"] = Gesture["description"].clone();
                for Key in ["Point", "End"] {
                    Shape["properties"][Key] = Definitions["PhonePoint"].clone();
                }
                *Gesture = Shape;
            }
            ToolSpec {
                Freeform: None,
                Name: Name.clone(),
                Description: Description.clone(),
                ImplementationDigest: StableJson::Digest(&("Phone", Name, Description, &Input)),
                InputSchema: Input,
                OutputSchema: json!({"type":"object"}),
                SideEffect: if Read {
                    SideEffect::None
                } else {
                    SideEffect::Reconcile
                },
                Attributes: if Action(Name).as_ref().is_some_and(Message) {
                    ToolAttributePolicy::AlwaysApproved("Phone", "Phone.Denied", ToolScope::Main)
                } else {
                    ToolAttributePolicy::Declared(
                        "Phone",
                        if Read {
                            ToolApprovalKind::Never
                        } else {
                            ToolApprovalKind::Effect
                        },
                        ToolScope::Main,
                    )
                },
            }
        })
        .collect()
}

fn Denied() -> Fault {
    Fault::New("Phone.Denied", "Phone action is not granted")
}
fn Stale() -> Fault {
    Fault::New("Phone.Stale", "Control or observation expired")
}
fn Invalid() -> Fault {
    Fault::New("Phone.Invalid", "Invalid phone exchange")
}
fn Offline() -> Fault {
    Fault::New("Phone.Offline", "Phone is not connected")
}
fn Unknown() -> Fault {
    Fault::New("Tool.EffectUnknown", "Phone delivery is unconfirmed")
}

type Slot = Arc<Mutex<Option<Targets::Lease>>>;
pub(super) struct Manager {
    Channel: Store,
    Runs: Mutex<BTreeMap<(String, String), BTreeMap<String, Slot>>>,
}
impl Manager {
    pub(super) fn New(Channel: Store) -> Self {
        Self {
            Channel,
            Runs: Mutex::new(BTreeMap::new()),
        }
    }
    async fn Send(
        &self,
        Device: &str,
        Cancel: &CancellationToken,
        Request: &PhoneDispatch,
        Receipt: Option<String>,
    ) -> Result<Value> {
        if Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let Write = Receipt.is_some();
        let Id = match Receipt {
            Some(Explicit) => Explicit,
            // Generate a receipt for a new operation.
            None => Id(),
        };
        let mut Arguments = json!(Request);
        Arguments["DeadlineMs"] = json!(chrono::Utc::now().timestamp_millis() + 15_000);
        ValidateDocument("PhoneDispatch", &Arguments).map_err(|_| Invalid())?;
        let Call = Mobile::Request::Call(ToolCall {
            Id: Id.clone(),
            Name: "Phone".into(),
            Arguments,
        });
        let Reply = match Send(&self.Channel, Cancel, Device, Call).await {
            Outcome::Reply(Reply) => Reply,
            Outcome::Offline => return Err(Offline()),
            Outcome::Cancelled | Outcome::Lost if Write => {
                // Only ask for the original receipt. The node atomically fences
                // a late delivery if the call has not yet reached its ledger.
                let Query = Mobile::Request::Recall(Id.clone());
                match Send(&self.Channel, &CancellationToken::new(), Device, Query).await {
                    Outcome::Reply(Reply) => Reply,
                    _ => return Err(Unknown()),
                }
            }
            Outcome::Cancelled => return Err(Fault::Cancelled()),
            Outcome::Lost => return Err(Offline()),
        };
        DecodeReply(&Id, *Reply, Write)
    }
}

fn DecodeReply(Id: &str, Reply: Mobile::Answer, Write: bool) -> Result<Value> {
    if Reply.Fault.is_some() && Reply.Result.is_some() {
        return Err(Unknown());
    }
    if let Some(Error) = Reply.Fault {
        if Error.Unknown == Some(true) {
            return Err(if Write { Unknown() } else { Offline() });
        }
        return Err(match Error.Code.as_str() {
            "Phone.Verification" => Fault::New(
                "Phone.Protected",
                "Device paused for verification. Stop and retain the task step without recording private data. After the operator returns control, observe the current result before continuing. Never repeat a previous action automatically.",
            ),
            "Phone.Loading" => Fault::New(
                "Phone.Busy",
                "Page loading. No input was sent. Wait and observe again before deciding the next step. Do not retry the action.",
            ),
            "Phone.Busy" => Fault::New("Phone.Busy", "Phone is in use"),
            "Phone.Stale" => Stale(),
            "Phone.Denied" => Denied(),
            "Phone.Protected" => Fault::New(
                "Phone.Protected",
                "Phone requires human control. Stop. After return, observe first and do not replay the last action.",
            ),
            "Phone.Offline" => Offline(),
            "Workspace.Offline" | "Phone.NotApplied" if Write => {
                Fault::New("Phone.NotApplied", "The original action was not applied")
            }
            "Workspace.Offline" => Offline(),
            "Phone.Invalid" => Invalid(),
            _ => Unknown(),
        });
    }
    let Result = Reply
        .Result
        .filter(|R| R.CallId == Id && R.Name == "Phone" && !R.IsError)
        .ok_or_else(Unknown)?;
    if Write && !VerifiedWrite(&Result.Content) {
        return Err(Unknown());
    }
    Ok(Result.Content)
}

fn EffectState(Sent: &Result<Value>) -> &'static str {
    match Sent {
        Ok(Value) if VerifiedWrite(Value) => "Confirmed",
        Err(Error)
            if matches!(
                Error.Code.as_str(),
                "Phone.Stale"
                    | "Phone.Busy"
                    | "Phone.Protected"
                    | "Phone.Denied"
                    | "Phone.NotApplied"
            ) =>
        {
            "None"
        }
        _ => "Unknown",
    }
}

pub(crate) fn RecalledEffect(Id: &str, Reply: Mobile::Answer) -> &'static str {
    EffectState(&DecodeReply(Id, Reply, true))
}

// Bind an approved action to one run, tool call, enrollment and connection.
// Persist only the digest of private identifiers and input references.
pub(super) fn Preview(Request: &PhoneDispatch, Call: &ToolCall) -> Option<ToolPreview> {
    if ReadOnly(&Request.Action) {
        return None;
    }
    let Phone = ArmillaryProtocol::PhonePlan {
        BindingRevision: Request.BindingRevision,
        PhoneId: Request.PhoneId.clone(),
        Package: Request.Package.clone(),
        Action: Request.Action.clone(),
        BindingDigest: StableJson::Digest(&(Request, Call)),
        ReviewId: if Business(&Request.Action) {
            Some(Call.Arguments["ObservationId"].as_str()?.to_owned())
        } else {
            None
        },
    };
    Some(ToolPreview::Phone(ArmillaryProtocol::PhoneToolPreview {
        Kind: "Phone".into(),
        Digest: StableJson::Digest(&json!(Phone)),
        Phone,
    }))
}

fn ResultWithReceipt(
    Call: &ToolCall,
    Approved: Option<&ToolPreview>,
    Outcome: Result<Value>,
) -> Result<ToolResult> {
    let mut Answer = match Outcome {
        Err(Error) if Error.Code == "Tool.EffectUnknown" => return Err(Error),
        Other => ToolResult(Call, Other),
    };
    if !Answer.IsError
        && let Some(Preview @ ToolPreview::Phone(_)) = Approved
    {
        if Answer.Content != json!({"Applied":true,"Verified":true}) {
            return Err(Unknown());
        }
        Answer.Receipt = Some(ArmillaryProtocol::EffectReceipt::Phone(
            ArmillaryProtocol::PhoneEffectReceipt {
                Kind: "Phone".into(),
                Phone: ArmillaryProtocol::PhoneReceipt {
                    Preview: Preview.clone(),
                    Applied: true,
                    Verified: true,
                },
            },
        ));
    }
    Ok(Answer)
}

impl JobManager {
    pub(super) async fn CheckPhone(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<(String, PhoneDispatch)> {
        if Context.Control.Cancel.is_cancelled() || Context.Control.IsPaused() {
            return Err(Fault::Cancelled());
        }
        let Action = Action(&Call.Name).ok_or_else(Denied)?;
        let Phone = Call.Arguments["PhoneId"].as_str().ok_or_else(Invalid)?;
        let Package = Call.Arguments["Package"].as_str().ok_or_else(Invalid)?;
        if Package != "org.armillary.fixture" && Business(&Action) {
            return Err(Denied());
        }
        let Visual =
            Call.Arguments.get("Locate").is_some() || Call.Arguments.get("Gesture").is_some();
        let (Device, View, Revision) = self
            .AuthorizedPhones(
                Context,
                &Call.Name,
                Interest::Target(Phone, Package, &Action),
                Visual,
            )
            .await?
            .into_iter()
            .find(|(_, P, _)| {
                P.PhoneId == Phone
                    && P.Applications
                        .iter()
                        .any(|App| App.Package == Package && App.Actions.contains(&Action))
            })
            .ok_or_else(Denied)?;
        match View.State {
            // The node distinguishes a renewal from a competing owner.
            PhoneState::Connected | PhoneState::Busy => {}
            PhoneState::Human => {
                return Err(Fault::New(
                    "Phone.Protected",
                    "Human control or pause is active. Stop using this mobile terminal until control is released. Then observe it again.",
                ));
            }
            _ => return Err(Offline()),
        }
        let Report = self
            .Store
            .OperatorPhone(
                self.Store.RunDispatchCaller(&Context.RunId).await?.Owner(),
                &Device,
                Phone,
            )
            .await?
            .ok_or_else(Denied)?;
        if Business(&Action)
            && (Report.RemoteHandoff != Some(true) || Report.Kind != PhoneKind::Emulator)
        {
            return Err(Denied());
        }
        if Message(&Action)
            && !Context
                .Snapshot
                .Recipe
                .Permissions
                .RequireApproval
                .contains(&Call.Name)
        {
            return Err(Denied());
        }
        let ConnectionId = Report.ConnectionId.ok_or_else(Offline)?;
        let Owner = StableJson::Digest(&(&Context.SessionId, &Context.RunId));
        let Request = PhoneDispatch {
            BindingRevision: Revision,
            PhoneId: Phone.into(),
            ConnectionId,
            Owner,
            Registration: Report.Registration,
            Phase: "Acquire".into(),
            Generation: None,
            DeadlineMs: 0,
            Package: Package.into(),
            Action,
            Operation: None,
        };
        if Visual
            && !self.Config.PhoneReadouts.iter().any(|G| {
                G.Visual && G.Matches(&Request, &Context.Snapshot.Recipe.Id, &Context.WorkspaceId)
            })
        {
            return Err(Denied());
        }
        Ok((Device, Request))
    }

    pub(super) async fn PhoneTool(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Approved: Option<&ToolPreview>,
        Capabilities: &Capabilities,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let Outcome = self
            .OperatePhone(Context, Call, Approved, Capabilities, Events)
            .await;
        ResultWithReceipt(Call, Approved, Outcome)
    }

    async fn ExecutePhone(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Device: &str,
        Request: &mut PhoneDispatch,
        Control: &PhoneControl,
    ) -> Result<PhoneExecution> {
        let Caller = self.Store.RunDispatchCaller(&Context.RunId).await?;
        self.Store.ConfirmLease(Caller.Owner(), Request).await?;
        let (_, Current) = self.CheckPhone(Context, Call).await?;
        if Request.BindingRevision != Current.BindingRevision
            || Request.ConnectionId != Current.ConnectionId
            || Request.Registration != Current.Registration
        {
            return Err(Stale());
        }
        let mut Payload = Call.Arguments.clone();
        Payload["Generation"] = json!(Control.Generation);
        Payload["ConnectionId"] = json!(Control.ConnectionId);
        Payload["Action"] = json!(Request.Action);
        ValidateDocument("PhoneOperation", &Payload).map_err(|_| Invalid())?;
        Request.Operation = Some(serde_json::from_value(Payload).map_err(|_| Invalid())?);
        Request.Phase = "Execute".into();
        let Receipt = (!ReadOnly(&Request.Action))
            .then(|| StableJson::Digest(&("Phone", &Context.SessionId, &Context.RunId, &Call.Id)));
        let Revision = match Request.BindingRevision {
            Some(Explicit) => Explicit,
            // The first binding revision is one.
            None => 1,
        };
        if let Some(Key) = &Receipt {
            self.Store
                .PhoneEffect(Caller.Owner(), &Request.PhoneId, Revision, Key, "Pending")
                .await?;
        }
        let Sent = self
            .Phones
            .Send(Device, &Context.Control.Cancel, Request, Receipt.clone())
            .await;
        if let Some(Key) = &Receipt {
            let State = EffectState(&Sent);
            self.Store
                .PhoneEffect(Caller.Owner(), &Request.PhoneId, Revision, Key, State)
                .await
                .map_err(|_| Unknown())?;
        }
        let Reply = Sent?;
        ValidateDocument("PhoneExecution", &Reply).map_err(|_| Unknown())?;
        serde_json::from_value(Reply).map_err(|_| Unknown())
    }

    async fn OperatePhone(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Approved: Option<&ToolPreview>,
        Capabilities: &Capabilities,
        Events: &dyn EventSink,
    ) -> Result<Value> {
        let Manager = &self.Phones;
        let (Device, mut Request) = self.CheckPhone(Context, Call).await?;
        if Preview(&Request, Call).as_ref() != Approved {
            return Err(Fault::New(
                "Approval.PreviewMismatch",
                "Phone action changed",
            ));
        }
        let Key = (Context.SessionId.clone(), Context.RunId.clone());
        let Slot = Manager
            .Runs
            .lock()
            .await
            .entry(Key)
            .or_default()
            .entry(Request.PhoneId.clone())
            .or_default()
            .clone();
        let mut Held = Slot
            .try_lock()
            .map_err(|_| Fault::New("Phone.Busy", "Phone request already running"))?;
        let Cancel = &Context.Control.Cancel;
        if let Some(Targets::Lease { Request: Prior, .. }) = Held.as_ref()
            && (Prior.BindingRevision != Request.BindingRevision
                || Prior.ConnectionId != Request.ConnectionId)
        {
            let Observe = Request.Action == PhoneAction::Observe
                && Prior.BindingRevision == Request.BindingRevision
                && Prior.Registration == Request.Registration;
            *Held = None;
            if !Observe {
                return Err(Stale());
            }
        }
        if let Some(Targets::Lease { Request: Prior, .. }) = Held.as_ref() {
            Request.Phase = "Renew".into();
            Request.Generation = Prior.Generation;
        } else if !matches!(Request.Action, PhoneAction::Observe | PhoneAction::Launch) {
            return Err(Stale());
        }
        let Reply = match Manager.Send(&Device, Cancel, &Request, None).await {
            Ok(Reply) => Reply,
            Err(Fault) => {
                if Fault.Code == "Phone.Stale" {
                    *Held = None;
                }
                return Err(Fault);
            }
        };
        ValidateDocument("PhoneControl", &Reply).map_err(|_| Invalid())?;
        let Control: PhoneControl = serde_json::from_value(Reply).map_err(|_| Invalid())?;
        if Control.PhoneId != Request.PhoneId
            || Control.Operation != Request.Phase
            || Control.ConnectionId != Request.ConnectionId
            || Request.Generation.is_some_and(|G| G != Control.Generation)
        {
            return Err(Stale());
        }
        Request.Generation = Some(Control.Generation);
        // Translate an opaque reference before the second authorization check.
        // A target acquired through visual access must retain that grant at dispatch.
        let Resolved;
        let Call = match Held.as_mut() {
            Some(Lease) => {
                Resolved = Lease.Resolve(Call, &Request)?;
                &Resolved
            }
            None if matches!(Request.Action, PhoneAction::Observe | PhoneAction::Launch) => Call,
            None => return Err(Stale()),
        };
        *Held = Some(Targets::Lease {
            Device: Device.clone(),
            Request: Request.clone(),
            Target: None,
        });
        let Answer = self
            .ExecutePhone(Context, Call, &Device, &mut Request, &Control)
            .await?;
        let Locate = Call.Arguments["Locate"].as_str();
        if Answer.Frame.is_some() != Locate.is_some() {
            return Err(Invalid());
        }
        if Request.Action == PhoneAction::Screenshot {
            if Answer.Applied || !Answer.Verified || Answer.Observation.is_some() {
                return Err(Invalid());
            }
            let Pixels = Answer.Pixels.as_deref().ok_or_else(Invalid)?;
            let (Node, Live) = self.CheckPhone(Context, Call).await?;
            if Node != Device
                || Request.ConnectionId != Live.ConnectionId
                || Request.Registration != Live.Registration
            {
                return Err(Stale());
            }
            return Box::pin(Capabilities.ReadPhone(Context, Call, Events, Pixels, None)).await;
        }
        if Answer.Pixels.is_some() {
            return Err(Invalid());
        }
        if Request.Action == PhoneAction::Observe {
            let Observation = Answer.Observation.ok_or_else(Invalid)?;
            if Observation.PhoneId != Request.PhoneId
                || Observation.Package != Request.Package
                || Observation.Generation != Control.Generation
                || Observation.ConnectionId != Control.ConnectionId
                || Answer.Applied
                || !Answer.Verified
            {
                return Err(Stale());
            }
            if let Some(Frame) = Answer.Frame {
                if !Observation.Elements.is_empty() {
                    return Err(Invalid());
                }
                let Verify = async || -> Result<()> {
                    let (Node, Live) = self.CheckPhone(Context, Call).await?;
                    if Node != Device
                        || Live.BindingRevision != Request.BindingRevision
                        || Live.ConnectionId != Request.ConnectionId
                        || Live.Registration != Request.Registration
                    {
                        return Err(Stale());
                    }
                    Ok(())
                };
                Verify().await?;
                let Point = if let Some(Point) = Answer.ControlPoint {
                    Some(Point)
                } else {
                    let Reply =
                        Box::pin(Capabilities.ReadPhone(Context, Call, Events, &Frame, Locate))
                            .await?;
                    serde_json::from_value(Reply["Point"].clone()).map_err(|_| Invalid())?
                };
                Verify().await?;
                let Target = Targets::Target::New(Observation.ObservationId, Point);
                let Reply = Target.Describe(&Request.PhoneId, &Request.Package);
                Held.as_mut().ok_or_else(Stale)?.Target = Some(Target);
                return Ok(Reply);
            }
            let mut Values = Vec::new();
            if Observation
                .Elements
                .iter()
                .any(|E| E.Role.starts_with("Readout."))
            {
                let (Node, Live) = self.CheckPhone(Context, Call).await?;
                if Node != Device
                    || Live.BindingRevision != Request.BindingRevision
                    || Live.ConnectionId != Request.ConnectionId
                    || Live.Registration != Request.Registration
                {
                    return Err(Stale());
                }
                for Element in &Observation.Elements {
                    if let Some(Value) = self
                        .Config
                        .PhoneReadouts
                        .iter()
                        .filter(|G| {
                            G.Matches(&Request, &Context.Snapshot.Recipe.Id, &Context.WorkspaceId)
                        })
                        .find_map(|G| G.Project(Element))
                    {
                        Values.push(Value);
                    }
                }
            }
            // Public values have no operation reference. Only static aliases accompany controls.
            let Elements: Vec<_> = Observation
                .Elements
                .into_iter()
                .filter(|Element| !Element.Role.starts_with("Readout."))
                .map(|Element| {
                    let Role = match Element.Role.as_str() {
                        "Button" | "Field" | "List" | "Text" | "OpenChat" | "SendMessage"
                        | "Checkout" | "Bill" => Element.Role,
                        _ => "Other".into(),
                    };
                    let mut Item=json!({"Reference":Element.Reference,"Role":Role,"Enabled":Element.Enabled});
                    if let Some(Label)=Element.Label.filter(|L| SafeAlias(L)) {
                        Item["Label"]=json!(Label);
                    }
                    Item
                })
                .collect();
            let mut Output = json!({"Untrusted":true,"PhoneId":Request.PhoneId,"Package":Request.Package,"ObservationId":Observation.ObservationId,"Elements":Elements});
            if !Values.is_empty() {
                Output["Readouts"] = json!(Values);
            }
            return Ok(Output);
        }
        if !Answer.Applied || !Answer.Verified || Answer.Observation.is_some() {
            return Err(Unknown());
        }
        Ok(json!({"Applied":true,"Verified":true}))
    }

    pub(crate) async fn EndPhones(&self, Session: &str, Run: &str) {
        self.PhoneChanges.End(Session, Run);
        let Manager = &self.Phones;
        let Some(Slots) = Manager
            .Runs
            .lock()
            .await
            .remove(&(Session.into(), Run.into()))
        else {
            return;
        };
        let Cancel = CancellationToken::new();
        let Release = futures_util::future::join_all(Slots.into_values().map(|Slot| {
            let Cancel = &Cancel;
            async move {
                if let Some(Targets::Lease {
                    Device,
                    mut Request,
                    ..
                }) = Slot.lock().await.take()
                {
                    Request.Phase = "Release".into();
                    if Manager.Send(&Device, Cancel, &Request, None).await.is_ok()
                        && self.Store.ReleasePhoneLease(&Request).await.is_err()
                    {
                        eprintln!("Phone lease release failed");
                    }
                }
            }
        }));
        // Let SendChecked finish removing pending calls on cancellation.
        tokio::pin!(Release);
        tokio::select! {
            _=&mut Release=>{},
            _=tokio::time::sleep(Duration::from_secs(2))=>{Cancel.cancel(); Release.await;}
        }
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn GestureSchemasAreValidOutsideTheProtocolDocument() {
        for (Name, Gesture) in [
            ("PhoneTap", json!({"Point":{"X":123,"Y":234}})),
            (
                "PhoneSwipe",
                json!({"Point":{"X":123,"Y":234},"End":{"X":222,"Y":333}}),
            ),
            (
                "PhoneInput",
                json!({"Point":{"X":123,"Y":234},"Text":"example"}),
            ),
        ] {
            let Tools = Specs(&BTreeMap::from([(Name.to_string(), "example".to_string())]));
            let Schema = &Tools[0].InputSchema;
            assert!(!Schema.to_string().contains("$ref"));
            let Validator = jsonschema::validator_for(Schema).unwrap();
            let mut Args = json!({"PhoneId":"a".repeat(64),"Package":"example.app","ObservationId":"12345678-1234-4123-8123-1234567890ab","Gesture":Gesture});
            assert!(Validator.is_valid(&Args));
            Args["Gesture"]["Point"]["X"] = json!(1001);
            assert!(!Validator.is_valid(&Args));
        }
    }
    #[test]
    fn OnlyBoundedIdentifiersAreExposedAsControlAliases() {
        assert!(SafeAlias("WorldClock"));
        for Invalid in ["", "1234", "Continue here", "A\nB", &"X".repeat(49)] {
            assert!(!SafeAlias(Invalid));
        }
    }

    #[test]
    fn ReadReceiptsAndMessagesAlwaysRequireApproval() {
        assert!(VerifiedWrite(&json!({"Applied":true,"Verified":true})));
        assert!(!VerifiedWrite(&json!({"Applied":true,"Verified":false})));
        for Name in ["PhoneOpenChat", "PhoneSendMessage"] {
            let List = Specs(&BTreeMap::from([(Name.to_owned(), "Test".to_owned())]));
            assert_eq!(List[0].Attributes.Approval.Kind, ToolApprovalKind::Always);
            assert_eq!(List[0].SideEffect, SideEffect::Reconcile);
            assert_eq!(List[0].InputSchema["additionalProperties"], false);
        }
        for Name in ["PhonePay", "PhoneSubmitOrder", "PhoneAuthenticate"] {
            assert!(Action(Name).is_none());
        }
    }

    #[test]
    fn PhonePreviewBindsEachCallAndConnectionButHidesNodeDetails() {
        let mut Request = PhoneDispatch {
            BindingRevision: Some(1),
            PhoneId: "a".repeat(64),
            Registration: Id(),
            ConnectionId: Id(),
            Owner: "b".repeat(64),
            Phase: "Acquire".into(),
            Generation: None,
            DeadlineMs: 0,
            Operation: None,
            Package: "org.armillary.fixture".into(),
            Action: PhoneAction::Tap,
        };
        let mut Call = ToolCall {
            Id: Id(),
            Name: "PhoneTap".into(),
            Arguments: json!({"ObservationId":Id(),"Reference":Id()}),
        };
        let First = Preview(&Request, &Call).unwrap();
        ArmillaryServerPorts::ValidatePreview(&First).unwrap();
        assert_eq!(Some(&First), Preview(&Request, &Call).as_ref());
        let Receipt = ResultWithReceipt(
            &Call,
            Some(&First),
            Ok(json!({"Applied":true,"Verified":true})),
        )
        .unwrap();
        ArmillaryServerPorts::ValidateResult(&Call, Some(&First), Receipt.clone()).unwrap();
        assert!(
            ResultWithReceipt(
                &Call,
                Some(&First),
                Ok(json!({"Applied":true,"Verified":false}))
            )
            .is_err()
        );
        let Body = json!(First).to_string();
        for Secret in [
            &Request.Registration,
            &Request.ConnectionId,
            &Request.Owner,
            &Call.Id,
        ] {
            assert!(!Body.contains(Secret));
        }
        let Old = std::mem::replace(&mut Request.ConnectionId, Id());
        assert_ne!(Some(&First), Preview(&Request, &Call).as_ref());
        let Changed = Preview(&Request, &Call).unwrap();
        assert!(ArmillaryServerPorts::ValidateResult(&Call, Some(&Changed), Receipt).is_err());
        Request.ConnectionId = Old;
        Call.Arguments["Reference"] = json!(Id());
        assert_ne!(Some(&First), Preview(&Request, &Call).as_ref());
        Request.Action = PhoneAction::Screenshot;
        assert!(Preview(&Request, &Call).is_none());
        let Specs = Specs(&BTreeMap::from([(
            "PhoneScreenshot".into(),
            "Inspect button".into(),
        )]));
        assert_eq!(Specs[0].SideEffect, SideEffect::None);
        assert_eq!(Specs[0].InputSchema["additionalProperties"], false);
        Request.Action = PhoneAction::Observe;
        assert!(Preview(&Request, &Call).is_none());
    }
    #[test]
    fn DriverSelectionAndRawCommandsAreNeverToolArguments() {
        let Arguments = json!({"PhoneId":"a".repeat(64),"Package":"example.app",
            "ObservationId":"12345678-1234-4123-8123-1234567890ab",
            "Reference":"12345678-1234-4123-8123-1234567890ac"});
        let Tools = Specs(&BTreeMap::from([("PhoneTap".into(), "Tap".into())]));
        let Validator = jsonschema::validator_for(&Tools[0].InputSchema).unwrap();
        assert!(Validator.is_valid(&Arguments));
        for Property in ["InputDriver", "Driver", "Command", "DevicePath"] {
            let mut Mutated = Arguments.clone();
            Mutated[Property] = json!("Other");
            assert!(!Validator.is_valid(&Mutated));
        }
        for Name in ["PhoneTap", "PhoneSwipe", "PhoneInput", "PhoneKey"] {
            let Tools = Specs(&BTreeMap::from([(Name.into(), "Test".into())]));
            let Schema = &Tools[0].InputSchema;
            assert_eq!(Schema["additionalProperties"], false);
            if Name != "PhoneKey" {
                assert_eq!(
                    Schema["properties"]["Gesture"]["additionalProperties"], false,
                    "{Name}"
                );
            }
        }
    }

    #[test]
    fn DelayedRecallUsesTheSameDecisionAsLiveDelivery() {
        let Failure = |Code: &str, Unknown| Mobile::Answer {
            Result: None,
            Fault: Some(ArmillaryProtocol::DeviceFault {
                Code: Code.into(),
                Message: "local detail".into(),
                Unknown,
            }),
        };
        for (Code, Mapped) in [
            ("Phone.Loading", "Phone.Busy"),
            ("Phone.Verification", "Phone.Protected"),
            ("Phone.Protected", "Phone.Protected"),
            ("Phone.Stale", "Phone.Stale"),
            ("Workspace.Offline", "Phone.NotApplied"),
            ("Phone.NotApplied", "Phone.NotApplied"),
        ] {
            assert_eq!(
                DecodeReply("id", Failure(Code, None), true)
                    .unwrap_err()
                    .Code,
                Mapped
            );
            assert_eq!(RecalledEffect("id", Failure(Code, None)), "None");
            assert_eq!(RecalledEffect("id", Failure(Code, Some(true))), "Unknown");
        }
        assert_eq!(RecalledEffect("id", Failure("Other", None)), "Unknown");
        let Call = ToolCall {
            Id: "id".into(),
            Name: "Phone".into(),
            Arguments: json!({}),
        };
        let Success = || Mobile::Answer {
            Result: Some(ToolResult(
                &Call,
                Ok(json!({"Applied":true,"Verified":true})),
            )),
            Fault: None,
        };
        assert_eq!(RecalledEffect("id", Success()), "Confirmed");
        assert_eq!(RecalledEffect("other", Success()), "Unknown");
        let mut Mixed = Success();
        Mixed.Fault = Failure("Phone.Loading", None).Fault;
        assert_eq!(RecalledEffect("id", Mixed), "Unknown");
        let mut Partial = Success();
        Partial.Result.as_mut().unwrap().Content["Verified"] = json!(false);
        assert_eq!(RecalledEffect("id", Partial), "Unknown");
    }
}
