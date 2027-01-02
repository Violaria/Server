//! The model supplies a frame reference and an action. Only the held lease
//! can supply the binding, geometry, connection and generation.
use super::*;
use ArmillaryServerPorts::Screen::{self, Control, LoopPolicy};
use std::time::Instant;

/// Writes out every nested type: a tool's schema stands on its own.
pub(in crate::Jobs) fn Expand(Shape: &mut Value, Definitions: &Value) {
    if let Some(Name) = Shape["$ref"]
        .as_str()
        .and_then(|R| R.strip_prefix("#/$defs/"))
    {
        *Shape = Definitions[Name].clone();
    }
    match Shape {
        Value::Object(Map) => Map.values_mut().for_each(|V| Expand(V, Definitions)),
        Value::Array(List) => List.iter_mut().for_each(|V| Expand(V, Definitions)),
        _ => (),
    }
}
pub(super) fn Schema(Definitions: &Value) -> Value {
    let Props = &Definitions["PhoneTapInput"]["properties"];
    let mut Input = json!({"type":"object","additionalProperties":false,
        "required":["PhoneId","Package","ObservationId","Number","Action"],
        "properties":{"PhoneId":Props["PhoneId"],"Package":Props["Package"],
            "ObservationId":Props["ObservationId"],"Number":Definitions["ScreenFrame"]["properties"]["Number"],
            "Action":Definitions["ScreenAction"]}});
    Expand(&mut Input, Definitions);
    Input
}

// Only the saved source can authorize storage. A governed locator takes an
// artifact reference and cannot run on a transient frame.
pub(super) fn Retain(Request: &PhoneDispatch, Locator: bool) -> Result<bool> {
    match Request
        .Screen
        .as_ref()
        .and_then(|C| C.Source.Settings.get("FrameRetention"))
        .map(String::as_str)
    {
        None | Some("Session") => Ok(true),
        Some("Transient") if Locator => Err(Fault::New(
            "Phone.Denied",
            "The selected locator requires a saved frame.",
        )
        .Param("Capability", "FrameRetention")),
        Some("Transient") => Ok(false),
        _ => Err(Invalid()),
    }
}

pub(super) fn Policy(Request: &PhoneDispatch) -> Result<Option<LoopPolicy>> {
    Request
        .Screen
        .as_ref()
        .map(|C| {
            LoopPolicy::Read(&C.Input)
                .map(|mut P| {
                    P.Revision = C.Revision;
                    P
                })
                .map_err(|_| Invalid())
        })
        .transpose()
}

fn Limit(Reason: Screen::Refusal) -> Fault {
    match Reason {
        Screen::Refusal::Exhausted => Fault::New(
            "Phone.Denied",
            "Screen loop ended or limit reached. Stop until the operator starts another run.",
        )
        .Param("Capability", "LoopBudget"),
        Screen::Refusal::Changed => Changed(),
        _ => Invalid(),
    }
}

pub(super) fn Start(
    Limits: &mut Option<Control>,
    Request: &PhoneDispatch,
    Now: Instant,
) -> Result<()> {
    match Policy(Request)? {
        Some(P) => Limits
            .get_or_insert_with(|| Control::New(P.clone(), Now))
            .Check(&P, Now)
            .map_err(Limit),
        None if Limits.is_some() => Err(Changed()),
        None => Ok(()),
    }
}

pub(super) fn Legacy(
    Limits: &mut Option<Control>,
    Request: &PhoneDispatch,
    Call: &ToolCall,
) -> Result<()> {
    if let Some(B) = Limits
        && !ReadOnly(&Request.Action)
    {
        let Planned = Call.Arguments["Gesture"]["HoldMs"]
            .as_u64()
            .map_or(Duration::ZERO, Duration::from_millis);
        B.Charge(Instant::now(), Planned, false).map_err(Limit)?;
    }
    Ok(())
}

pub(super) fn Changed() -> Fault {
    Fault::New("Phone.Denied","Screen target configuration changed. End this run and start a new run with the updated configuration.").Param("Capability","ScreenConfiguration")
}

// These are permission categories. Only the selected equipment can decide
// whether the action is supported.
pub(super) fn Class(Request: &PhoneDispatch, Call: &ToolCall) -> Result<Option<PhoneAction>> {
    if Policy(Request)?.ok_or_else(Denied)?.Preview() {
        return Ok(None);
    }
    let Action = serde_json::from_value(Call.Arguments["Action"].clone()).map_err(|_| Invalid())?;
    Ok(Screen::Permission(&Action))
}
impl JobManager {
    // A preview binds the consent digest to the already held lease. Query
    // live permissions once at invocation, including after an approval wait.
    pub(in crate::Jobs) async fn StepPreview(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<PhoneDispatch> {
        let State = self.Phones.Lock(Context, Call).await?;
        let mut Request = State.Lease.as_ref().ok_or_else(Stale)?.Request.clone();
        Request.Action = Class(&Request, Call)?.map_or(PhoneAction::Observe, |A| A);
        Request.Generation = None;
        Request.Phase = "Acquire".into();
        Request.DeadlineMs = 0;
        Request.Operation = None;
        Request.Step = None;
        Ok(Request)
    }
}
pub(super) enum Next {
    Local(Value, Duration),
    Dispatch(Box<ArmillaryProtocol::ScreenStep>),
}
pub(super) fn Plan(
    Target: &Targets::Target,
    Request: &PhoneDispatch,
    Call: &ToolCall,
    Limits: &mut Control,
    Equipment: Option<&ArmillaryProtocol::ScreenCatalog>,
) -> Result<Next> {
    let (F, _) = Target.Frame.as_ref().ok_or_else(Stale)?;
    let Config = Request.Screen.as_ref().ok_or_else(Denied)?;
    let A = &Call.Arguments["Action"];
    let Step = Screen::Decode(
        &json!({"Version":"1","TargetId":Config.TargetId,"ConnectionId":Request.ConnectionId,
        "Generation":Request.Generation,"Frame":F,"Action":A}),
    )
    .map_err(Limit)?;
    let P = Limits.Policy();
    let Duration = A["DurationMs"]
        .as_u64()
        .map_or(Duration::ZERO, Duration::from_millis);
    let (Plan, Planned) = if !P.Preview()
        && let Some(Required) = Screen::Permission(&Step.Action)
    {
        let Missing = |C: Screen::Missing| {
            let Name = format!("{C:?}");
            Fault::New("Phone.Denied", format!("Missing screen capability: {Name}"))
                .Param("Capability", Name)
        };
        let mut Gear = Screen::Equipment::Select(
            Equipment.ok_or_else(|| Missing(Screen::Missing::Input))?,
            Config,
        )
        .map_err(Missing)?;
        if Gear.Source.CalibrationFeedback {
            Gear.Input.CalibrationPending = false;
        }
        Gear.Plan(&Step.Action).map_err(Missing)?;
        if Required != Request.Action
            || (Required == PhoneAction::Launch && A["Application"] != Request.Package)
        {
            return Err(Denied());
        }
        if Screen::Activates(&Step.Action)
            && !Target.ModelCoordinates
            && !Screen::AtTarget(&Step, Target.Point.as_ref().ok_or_else(Stale)?)
        {
            return Err(Stale());
        }
        (Next::Dispatch(Box::new(Step)), Duration)
    } else {
        let mut Reply = json!({"Kind":A["Kind"],"Applied":false,"Preview":P.Preview(),"Mode":P.Mode,
            "Frame":{"Number":F.Number,"Width":F.Width,"Height":F.Height}});
        for Key in [
            "Point",
            "End",
            "Contacts",
            "DurationMs",
            "MaximumMs",
            "Button",
            "Steps",
        ] {
            if let Some(Value) = A.get(Key) {
                Reply[Key] = Value.clone();
            }
        }
        if P.Preview() && (A.get("Point").is_some() || A.get("Contacts").is_some()) {
            Reply["GuideColor"] = json!(
                Config
                    .Source
                    .Settings
                    .get("GuideColor")
                    .map_or("Amber", String::as_str)
            );
            if let Some(Picture) = &Target.Picture {
                Reply["Picture"] = json!(Picture);
            }
        }
        if A["Kind"] == "Say" {
            Reply["Text"] = A["Text"].clone();
        }
        let Wait = if let ArmillaryProtocol::ScreenAction::Wait(W) = &Step.Action
            && !P.Preview()
        {
            let Short = Screen::PreferShort(&Config.Input).map_err(|_| Invalid())?;
            let Ms = Screen::WaitMs(W, Short, uuid::Uuid::new_v4().as_u128() as u16)
                .map_err(|_| Invalid())?;
            Reply["WaitMs"] = json!(Ms);
            Duration::from_millis(Ms.into())
        } else {
            Duration::ZERO
        };
        (Next::Local(Reply, Wait), Wait)
    };
    Limits
        .Charge(Instant::now(), Planned, A["Kind"] == "Done")
        .map_err(Limit)?;
    Ok(Plan)
}
// Both local and device actions count inference from receipt of the verified
// frame. Capture and transport to the Host belong to ObservationMs.
pub(super) fn Summary(
    Target: &Targets::Target,
    Limits: Option<&Control>,
    Started: Instant,
) -> Option<Value> {
    let (Frame, At) = Target.Frame.as_ref()?;
    let Now = Instant::now();
    let mut Result = json!({"Number":Frame.Number,"FrameToCallMs":Started.saturating_duration_since(*At).as_millis(),
        "ActionMs":Now.saturating_duration_since(Started).as_millis()});
    if let Some(Counter) = Limits {
        Result["Loop"] = Counter.Progress(Now);
    }
    Some(Result)
}

#[cfg(test)]
mod Tests;
