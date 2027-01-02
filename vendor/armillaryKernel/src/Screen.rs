//! Shared screen action admission. A frame is a single-use lease on an
//! observation, not a grant. The caller still owns permission and receipts.
mod Catalog;
mod Planning;
pub use Planning::{Capabilities, DesktopPart, Equipment, Method, Missing, Positioning};
mod Policy;
use ArmillaryProtocol::{ScreenAction, ScreenPoint, ScreenStep, ValidateDocument};
pub use Catalog::{ValidateCatalog, ValidateComponent, ValidateConfiguration};
pub use Policy::{Control, Policy as LoopPolicy};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Invalid,
    Stale,
    OutOfBounds,
    Changed,
    Exhausted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Input,
    Preview,
    Wait,
    Say,
    Done,
}

/// The envelope, the physical lease and each device reply are independent
/// inputs. Only the first acquisition can return a previously unknown generation.
pub fn MatchesLease(
    Request: &ArmillaryProtocol::PhoneDispatch,
    Target: &str,
    Connection: &str,
    Generation: u64,
) -> bool {
    Request.PhoneId == Target
        && Request.ConnectionId == Connection
        && match Request.Generation {
            Some(Expected) => Generation == Expected,
            None => Request.Phase == "Acquire",
        }
}

pub fn Decode(Value: &serde_json::Value) -> Result<ScreenStep, Refusal> {
    ValidateDocument("ScreenStep", Value).map_err(|_| Refusal::Invalid)?;
    let Step: ScreenStep = serde_json::from_value(Value.clone()).map_err(|_| Refusal::Invalid)?;
    Validate(&Step)?;
    Ok(Step)
}
pub fn PreferShort(Input: &ArmillaryProtocol::ScreenComponent) -> Result<bool, Missing> {
    match Input.Settings.get("Distribution").map(String::as_str) {
        Some("Short") => Ok(true),
        None | Some("Uniform") => Ok(false),
        _ => Err(Missing::InvalidConfiguration),
    }
}

pub fn Delay(Minimum: u16, Maximum: u16, PreferShort: bool, Random: u16) -> Result<u16, Missing> {
    if Minimum > Maximum {
        return Err(Missing::Target);
    }
    let N = u64::from(Random);
    let U = if PreferShort { N * N / 65536 } else { N };
    Ok(Minimum + (U * (u64::from(Maximum - Minimum) + 1) / 65536) as u16)
}

pub fn WaitMs(
    Wait: &ArmillaryProtocol::ScreenWait,
    Short: bool,
    Seed: u16,
) -> Result<u16, Missing> {
    let Min = u16::try_from(Wait.DurationMs).map_err(|_| Missing::Timeout)?;
    let Max = match Wait.MaximumMs {
        Some(Ms) => u16::try_from(Ms).map_err(|_| Missing::Timeout)?,
        None => Min,
    };
    Delay(Min, Max, Short, Seed)
}

pub fn Validate(Step: &ScreenStep) -> Result<(), Refusal> {
    let Inside = |P: &ScreenPoint| P.X < Step.Frame.Width && P.Y < Step.Frame.Height;
    use ScreenAction::*;
    let Valid = match &Step.Action {
        Move(A) => Inside(&A.Point),
        Click(A) => Inside(&A.Point),
        DoubleClick(A) => Inside(&A.Point),
        Drag(A) => Inside(&A.Point) && Inside(&A.End),
        LongPress(A) => Inside(&A.Point),
        Scroll(A) => Inside(&A.Point),
        Touch(A) => A
            .Contacts
            .iter()
            .all(|C| Inside(&C.Start) && C.End.as_ref().is_none_or(Inside)),
        Wait(A) if A.MaximumMs.is_some_and(|Max| Max < A.DurationMs) => {
            return Err(Refusal::Invalid);
        }
        Key(_) | Type(_) | Wait(_) | Open(_) | Say(_) | Done(_) => true,
    };
    if !Valid {
        return Err(Refusal::OutOfBounds);
    }
    Ok(())
}

/// The permission category authorizes a family of actions. The original
/// action is still required to plan and execute the step.
pub fn Permission(Action: &ScreenAction) -> Option<ArmillaryProtocol::PhoneAction> {
    use ArmillaryProtocol::PhoneAction as Grant;
    use ScreenAction::*;
    Some(match Action {
        Move(_) | Scroll(_) | Drag(_) => Grant::Swipe,
        Touch(T) if T.Contacts.iter().any(|C| C.End.is_some()) => Grant::Swipe,
        Touch(_) | Click(_) | DoubleClick(_) | LongPress(_) => Grant::Tap,
        Type(_) => Grant::Input,
        Key(_) => Grant::Key,
        Open(_) => Grant::Launch,
        Wait(_) | Say(_) | Done(_) => return None,
    })
}

pub fn Pixels(
    Point: &ArmillaryProtocol::PhonePoint,
    Frame: &ArmillaryProtocol::ScreenFrame,
) -> ScreenPoint {
    ScreenPoint {
        X: Frame.Width.saturating_sub(1) * Point.X / 1000,
        Y: Frame.Height.saturating_sub(1) * Point.Y / 1000,
    }
}
/// A stationary contact activates whatever lies beneath it, even when another
/// contact of the same gesture moves and the gesture is granted as a swipe.
pub fn Activates(Action: &ScreenAction) -> bool {
    use ScreenAction::*;
    match Action {
        Click(_) | DoubleClick(_) | LongPress(_) => true,
        Touch(A) => A.Contacts.iter().any(|C| C.End.is_none()),
        _ => false,
    }
}

/// Every contact must start and stay on the single located target.
pub fn AtTarget(Step: &ScreenStep, Point: &ArmillaryProtocol::PhonePoint) -> bool {
    use ScreenAction::*;
    let Target = Pixels(Point, &Step.Frame);
    match &Step.Action {
        Click(A) => A.Point == Target,
        DoubleClick(A) => A.Point == Target,
        LongPress(A) => A.Point == Target,
        Touch(A) => {
            !A.Contacts.is_empty()
                && A.Contacts
                    .iter()
                    .all(|C| C.End.is_none() && C.Start == Target)
        }
        _ => false,
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;
    fn Action() -> serde_json::Value {
        let Id = "12345678-1234-4567-8901-123456789012";
        json!({"TargetId":"phone","ConnectionId":Id,"Generation":1,"Version":"1",
            "Frame":{"ObservationId":Id,"Number":5,"Width":12,"Height":30,"Space":"DevicePixels"},
            "Action":{"Kind":"LongPress","Point":{"X":11,"Y":29},"DurationMs":550}})
    }
    #[test]
    fn WaitingHasNoImplicitJitterOrReversedRange() {
        let mut Data = Action();
        Data["Action"] = json!({"Kind":"Wait","DurationMs":80});
        let ScreenAction::Wait(Fixed) = Decode(&Data).unwrap().Action else {
            panic!()
        };
        assert_eq!(WaitMs(&Fixed, true, u16::MAX), Ok(80));
        Data["Action"]["MaximumMs"] = json!(79);
        assert_eq!(Decode(&Data), Err(Refusal::Invalid));
        Data["Action"]["MaximumMs"] = json!(200);
        let ScreenAction::Wait(Window) = Decode(&Data).unwrap().Action else {
            panic!()
        };
        assert_eq!(WaitMs(&Window, false, 0), Ok(80));
        assert_eq!(WaitMs(&Window, false, u16::MAX), Ok(200));
        assert!(WaitMs(&Window, true, 32768).unwrap() < WaitMs(&Window, false, 32768).unwrap());
    }
    #[test]
    fn EveryContactAndEndpointIsBounded() {
        let mut Data = Action();
        Data["Action"] = json!({"Kind":"Touch","Contacts":[{"Start":{"X":1,"Y":2}},{"Start":{"X":3,"Y":4},"End":{"X":12,"Y":0}}],"DurationMs":50});
        assert_eq!(Decode(&Data), Err(Refusal::OutOfBounds));
        Data["Action"]["Contacts"][1]["End"]["X"] = json!(11);
        assert!(Decode(&Data).is_ok());
        Data["Action"]["Raw"] = json!([0]);
        assert_eq!(Decode(&Data), Err(Refusal::Invalid));
    }
    #[test]
    fn EveryStationaryContactMustLieOnTheLocatedTarget() {
        let Target = ArmillaryProtocol::PhonePoint { X: 500, Y: 500 };
        let Hit = json!({"X":5,"Y":14});
        let Other = json!({"X":9,"Y":3});
        for (Contacts, Stationary, Accepted) in [
            (json!([{"Start":Hit}]), true, true),
            (json!([{"Start":Hit},{"Start":Hit}]), true, true),
            (json!([{"Start":Other}]), true, false),
            (json!([{"Start":Hit},{"Start":Other}]), true, false),
            (json!([{"Start":Other},{"Start":Hit}]), true, false),
            (
                json!([{"Start":Hit,"End":Other},{"Start":Hit}]),
                true,
                false,
            ),
            (
                json!([{"Start":Hit,"End":Other},{"Start":Other}]),
                true,
                false,
            ),
            (json!([{"Start":Hit,"End":Other}]), false, false),
        ] {
            let mut Data = Action();
            Data["Action"] = json!({"Kind":"Touch","Contacts":Contacts,"DurationMs":50});
            let Step = Decode(&Data).unwrap();
            assert_eq!(Activates(&Step.Action), Stationary, "{Contacts}");
            assert_eq!(AtTarget(&Step, &Target), Accepted, "{Contacts}");
        }
    }
}
