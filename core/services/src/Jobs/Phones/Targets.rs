//! The per-run phone slot owns the only live target. The device separately
//! expires the observation and checks the foreground immediately before input.
use super::*;

pub(super) struct Lease {
    pub Device: String,
    pub Request: PhoneDispatch,
    pub Target: Option<Target>,
}

pub(super) struct Target {
    Observation: String,
    Reference: String,
    Point: Option<PhonePoint>,
}

impl Target {
    pub(super) fn New(Observation: String, Point: Option<PhonePoint>) -> Self {
        Self {
            Observation,
            Reference: Id(),
            Point,
        }
    }
    pub(super) fn Describe(&self, Phone: &str, Package: &str) -> Value {
        let mut Result = json!({"Untrusted":true,"PhoneId":Phone,"Package":Package,
            "ObservationId":self.Observation,"Point":self.Point});
        if self.Point.is_some() {
            Result["Reference"] = json!(self.Reference);
        }
        Result
    }
    fn Consume(&mut self, Args: &mut Value) -> Result<()> {
        let Result = self.Resolve(Args);
        // A rejected tap must not turn the same observation into an
        // unrestricted gesture on a subsequent attempt.
        self.Point = None;
        Result
    }
    fn Resolve(&self, Args: &mut Value) -> Result<()> {
        let Point = self.Point.as_ref().ok_or_else(Stale)?;
        if Args["ObservationId"] != self.Observation {
            return Err(Stale());
        }
        if let Some(Gesture) = Args.get("Gesture") {
            if Gesture["Point"] != json!(Point) || Args.get("Reference").is_some() {
                return Err(Stale());
            }
            return Ok(());
        }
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

impl Lease {
    pub(super) fn Resolve(&mut self, Call: &ToolCall, Request: &PhoneDispatch) -> Result<ToolCall> {
        let mut Resolved = Call.clone();
        if let Some(Target) = self.Target.as_mut()
            && Request.Action == PhoneAction::Tap
        {
            if self.Request.Package != Request.Package
                || self.Request.PhoneId != Request.PhoneId
                || self.Request.Registration != Request.Registration
                || self.Request.Generation != Request.Generation
            {
                return Err(Stale());
            }
            Target.Consume(&mut Resolved.Arguments)?;
        }
        Ok(Resolved)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn LocatedReferencesBindBothThePageAndThePoint() {
        let Target = Target::New("page".into(), Some(PhonePoint { X: 500, Y: 300 }));
        let Reply = Target.Describe("phone", "example.app");
        let mut Args = json!({"ObservationId":"page","Reference":Reply["Reference"]});
        for (K, V) in [("ObservationId", "past"), ("Reference", "other")] {
            let mut Bad = Args.clone();
            Bad[K] = json!(V);
            assert!(Target.Resolve(&mut Bad).is_err());
        }
        Target.Resolve(&mut Args).unwrap();
        assert!(Args.get("Reference").is_none());
        assert_eq!(Args["Gesture"]["Point"], Reply["Point"]);
        Target.Resolve(&mut Args).unwrap();
        Args["Gesture"]["Point"]["X"] = json!(42);
        assert!(Target.Resolve(&mut Args).is_err());
    }
    #[test]
    fn RejectedReferenceCannotFallThroughToACoordinateRetry() {
        let mut Target = Target::New("page".into(), Some(PhonePoint { X: 500, Y: 300 }));
        let mut Wrong = json!({"ObservationId":"page","Reference":"old"});
        assert!(Target.Consume(&mut Wrong).is_err());
        let mut Retry = json!({"ObservationId":"page","Gesture":{"Point":{"X":500,"Y":300}}});
        assert!(Target.Consume(&mut Retry).is_err());
    }
    #[test]
    fn MissingTargetCannotBecomeAGuessedTap() {
        let Target = Target::New("page".into(), None);
        assert!(
            Target
                .Describe("phone", "example.app")
                .get("Reference")
                .is_none()
        );
        assert!(
            Target
                .Resolve(&mut json!({"ObservationId":"page","Gesture":{"Point":{"X":1,"Y":1}}}))
                .is_err()
        );
    }
}
