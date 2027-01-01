//! The per-run phone slot owns the only live target. The device separately
//! expires the observation and checks the foreground immediately before input.
use super::*;

// Both replies arrive independently from the device. Bind each to the
// request, never accept an observation on the strength of a control reply.
pub(super) fn CheckReply(
    Request: &PhoneDispatch,
    Phone: &str,
    Connection: &str,
    Generation: u64,
) -> Result<()> {
    if !ArmillaryServerPorts::Screen::MatchesLease(Request, Phone, Connection, Generation) {
        return Err(Stale());
    }
    Ok(())
}

pub(in crate::Jobs) struct Lease {
    pub Device: String,
    pub Request: PhoneDispatch,
    pub(super) Target: Option<Target>,
}

pub(super) struct Target {
    pub(super) Observation: String,
    Reference: String,
    pub(super) ModelCoordinates: bool,
    pub(super) Point: Option<PhonePoint>,
    pub(super) Frame: Option<(ScreenFrame, std::time::Instant)>,
    pub(super) Picture: Option<ArmillaryProtocol::ArtifactRef>,
}

impl Target {
    pub(super) fn New(Observation: String, Point: Option<PhonePoint>) -> Self {
        Self {
            Observation,
            Reference: Id(),
            ModelCoordinates: false,
            Point,
            Frame: None,
            Picture: None,
        }
    }
    pub(super) fn Describe(&self, Phone: &str, Package: &str, Requested: Option<&str>) -> Value {
        let mut Result = json!({"Untrusted":true,"PhoneId":Phone,"Package":Package,
            "ObservationId":self.Observation,"Point":self.Point});
        if self.Point.is_some() {
            Result["Reference"] = json!(self.Reference);
            // Echo only the current caller's query. A fallback estimate
            // does not establish a match with an actionable control.
            if let Some(Label) = Requested.map(str::trim).filter(|L| !L.is_empty()) {
                Result["RequestedLabel"] = json!(Label);
            }
        }
        Result
    }
    fn Resolve(&self, Args: &mut Value) -> Result<()> {
        if let Some(Gesture) = Args.get("Gesture") {
            if (!self.ModelCoordinates
                && self
                    .Point
                    .as_ref()
                    .is_none_or(|P| Gesture["Point"] != json!(P)))
                || Args.get("Reference").is_some()
            {
                return Err(Stale());
            }
            return Ok(());
        }
        let Point = self.Point.as_ref().ok_or_else(Stale)?;
        if Args["Reference"] != self.Reference {
            return Err(Stale());
        }
        Args.as_object_mut()
            .ok_or_else(Invalid)?
            .remove("Reference");
        Args["Gesture"] = json!({"Point":Point});
        Ok(())
    }
}

pub(super) fn UsesFrame(Action: &PhoneAction) -> bool {
    matches!(
        Action,
        PhoneAction::Tap | PhoneAction::Swipe | PhoneAction::Input | PhoneAction::Key
    )
}

impl Lease {
    pub(super) fn Consume(
        &mut self,
        Call: &mut ToolCall,
        Request: &PhoneDispatch,
    ) -> Result<Option<Target>> {
        let Step = Call.Name == "ScreenStep";
        // Take before validation. Even a rejected reference spends the frame.
        let Some(T) = self.Target.take() else {
            if Step || Call.Arguments.get("Gesture").is_some() {
                return Err(Stale());
            }
            return Ok(None);
        };
        if !Step && !UsesFrame(&Request.Action) {
            return Ok(None);
        }
        if self.Request.Package != Request.Package
            || Call.Arguments["ObservationId"] != T.Observation
            || match &T.Frame {
                Some((Frame, At)) => {
                    At.elapsed() >= Duration::from_secs(LimitPhoneLeaseSeconds)
                        || (Step && Call.Arguments["Number"] != Frame.Number)
                }
                None => Step,
            }
        {
            return Err(Stale());
        }
        if !Step && Request.Action == PhoneAction::Tap {
            T.Resolve(&mut Call.Arguments)?;
        }
        Ok(Some(T))
    }
}
#[cfg(test)]
mod Tests {
    use super::*;
    fn Setup(Action: PhoneAction, Target: Target) -> (Lease, PhoneDispatch, ToolCall) {
        let Request = PhoneDispatch {
            Screen: None,
            BindingRevision: Some(1),
            PhoneId: "a".repeat(64),
            Registration: Id(),
            ConnectionId: Id(),
            Owner: "b".repeat(64),
            Phase: "Renew".into(),
            Generation: Some(1),
            DeadlineMs: 0,
            Operation: None,
            Step: None,
            Package: "example.app".into(),
            Action,
        };
        let Lease = Lease {
            Device: Id(),
            Request: Request.clone(),
            Target: Some(Target),
        };
        let Call = ToolCall {
            Id: Id(),
            Name: "phone".into(),
            Arguments: json!({"ObservationId":"page"}),
        };
        (Lease, Request, Call)
    }
    #[test]
    fn AReferenceOrCoordinateAttemptSpendsTheLeaseTargetEvenOnFailure() {
        let Point = PhonePoint { X: 500, Y: 300 };
        for (Model, First, Valid) in [
            (false, json!({"Reference":"current"}), true),
            (false, json!({"Reference":"old"}), false),
            (
                false,
                json!({"Reference":"current","ObservationId":"old"}),
                false,
            ),
            (false, json!({"Gesture":{"Point":Point}}), true),
            (false, json!({"Gesture":{"Point":{"X":42,"Y":300}}}), false),
            (true, json!({"Gesture":{"Point":Point}}), true),
            (
                true,
                json!({"Gesture":{"Point":Point},"Reference":"other"}),
                false,
            ),
        ] {
            let mut Target = Target::New("page".into(), (!Model).then_some(Point.clone()));
            Target.ModelCoordinates = Model;
            let Reply = Target.Describe("phone", "example.app", None);
            let (mut Lease, Request, mut Call) = Setup(PhoneAction::Tap, Target);
            Call.Arguments
                .as_object_mut()
                .unwrap()
                .extend(First.as_object().unwrap().clone());
            if Call.Arguments["Reference"] == "current" {
                Call.Arguments["Reference"] = Reply["Reference"].clone();
            }
            assert_eq!(Lease.Consume(&mut Call, &Request).is_ok(), Valid);
            if Valid {
                assert!(Call.Arguments.get("Reference").is_none());
                assert_eq!(Call.Arguments["Gesture"]["Point"], json!(Point));
            }
            Call.Arguments = json!({"ObservationId":"page","Gesture":{"Point":Point}});
            assert!(Lease.Consume(&mut Call, &Request).is_err());
        }
    }
    #[test]
    fn MissingTargetCannotBecomeAGuessedTap() {
        let Target = Target::New("page".into(), None);
        assert!(
            Target
                .Describe("phone", "example.app", None)
                .get("Reference")
                .is_none()
        );
        assert!(
            Target
                .Resolve(&mut json!({"ObservationId":"page","Gesture":{"Point":{"X":1,"Y":1}}}))
                .is_err()
        );
    }

    #[test]
    fn OnlyAnExplicitControlMatchCanEchoTheExistingQuery() {
        let Item = Target::New("page".into(), Some(PhonePoint { X: 50, Y: 40 }));
        let Reply = Item.Describe("device", "example.app", Some("  Menu "));
        assert_eq!(Reply["RequestedLabel"], "Menu");
        assert_eq!(Reply["Untrusted"], true);
        assert!(
            Item.Describe("device", "example.app", None)
                .get("RequestedLabel")
                .is_none()
        );
        let Missing = Target::New("page".into(), None);
        assert!(
            Missing
                .Describe("device", "example.app", Some("Menu"))
                .get("RequestedLabel")
                .is_none()
        );
    }
    #[test]
    fn NonPointerActionsMustMatchTheSameVisualObservation() {
        for Action in [PhoneAction::Swipe, PhoneAction::Input, PhoneAction::Key] {
            let (mut Lease, Request, mut Call) = Setup(Action, Target::New("page".into(), None));
            assert!(Lease.Consume(&mut Call, &Request).unwrap().is_some());
            assert!(Lease.Target.is_none());
            Lease.Target = Some(Target::New("page".into(), None));
            Call.Arguments["ObservationId"] = json!("old");
            assert!(Lease.Consume(&mut Call, &Request).is_err());
        }
    }
}
