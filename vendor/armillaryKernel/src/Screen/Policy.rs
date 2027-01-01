//! Limits belong to the saved target, never to a model-generated step.
use super::Refusal;
use ArmillaryProtocol::{ScreenComponent, ScreenMode};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    pub Mode: ScreenMode,
    pub Steps: u64,
    pub Revision: u64,
    pub Time: Duration,
}

impl Policy {
    pub const Defaults: [(&'static str, &'static str); 3] = [
        ("OperationMode", "Drive"),
        ("StepLimit", "256"),
        ("TimeLimitSeconds", "600"),
    ];
    pub fn Read(Input: &ScreenComponent) -> Result<Self, Refusal> {
        let mut Values = Vec::new();
        for (Key, Default) in Self::Defaults {
            let Value = Input.Settings.get(Key).map_or(Default, String::as_str);
            if Key != "OperationMode" && !matches!(Value.parse::<u32>(), Ok(1..)) {
                return Err(Refusal::Invalid);
            }
            Values.push(Value);
        }
        let Mode =
            serde_json::from_value(serde_json::json!(Values[0])).map_err(|_| Refusal::Invalid)?;
        Ok(Self {
            Mode,
            Revision: 0,
            Steps: Values[1].parse().map_err(|_| Refusal::Invalid)?,
            Time: Duration::from_secs(Values[2].parse().map_err(|_| Refusal::Invalid)?),
        })
    }
    pub fn Preview(&self) -> bool {
        matches!(self.Mode, ScreenMode::Guide | ScreenMode::DryRun)
    }
}

/// One budget is retained until the run ends, including across reconnections.
pub struct Control {
    Policy: Policy,
    Started: Instant,
    Count: u64,
    Ended: bool,
}
impl Control {
    pub fn New(Policy: Policy, Started: Instant) -> Self {
        Self {
            Policy,
            Started,
            Count: 0,
            Ended: false,
        }
    }
    pub fn Policy(&self) -> &Policy {
        &self.Policy
    }
    pub fn Check(&self, Policy: &Policy, Now: Instant) -> Result<(), Refusal> {
        if &self.Policy != Policy {
            return Err(Refusal::Changed);
        }
        if self.Ended || self.Count >= Policy.Steps || Now >= self.Deadline() {
            return Err(Refusal::Exhausted);
        }
        Ok(())
    }
    pub fn Charge(&mut self, Now: Instant, Planned: Duration, Last: bool) -> Result<(), Refusal> {
        self.Check(&self.Policy, Now)?;
        if Planned >= self.Deadline().saturating_duration_since(Now) {
            return Err(Refusal::Exhausted);
        }
        self.Count += 1;
        self.Ended = Last;
        Ok(())
    }
    pub fn Deadline(&self) -> Instant {
        self.Started + self.Policy.Time
    }
    pub fn Progress(&self, Now: Instant) -> serde_json::Value {
        let Used = Now.saturating_duration_since(self.Started);
        serde_json::json!({
            "Mode":self.Policy.Mode,"Steps":self.Count,"StepLimit":self.Policy.Steps,
            "UsedMs":Used.as_millis(),"LimitMs":self.Policy.Time.as_millis(),
            "Half":self.Count * 2 >= self.Policy.Steps || Used >= self.Policy.Time / 2,
            "Ended":self.Ended,"Exhausted":self.Count >= self.Policy.Steps || Used >= self.Policy.Time
        })
    }
}
#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;
    fn Part(Settings: serde_json::Value) -> ScreenComponent {
        serde_json::from_value(json!({"Driver":"Pad","Endpoint":"Test","Settings":Settings}))
            .unwrap()
    }
    #[test]
    fn LimitsComeFromTheSelectedComponent() {
        assert!(Policy::Read(&Part(json!({"StepLimit":"0"}))).is_err());
        assert!(Policy::Read(&Part(json!({"TimeLimitSeconds":"-1"}))).is_err());
        let P = Policy::Read(&Part(json!({"StepLimit":"17","OperationMode":"Guide"}))).unwrap();
        assert_eq!(P.Steps, 17);
        assert!(P.Preview());
    }
    #[test]
    fn StepsTimeAndDoneAreIndependentFences() {
        let Start = Instant::now();
        let P = Policy::Read(&Part(json!({"StepLimit":"3","TimeLimitSeconds":"30"}))).unwrap();
        let mut B = Control::New(P.clone(), Start);
        assert_eq!(B.Progress(Start)["Half"], false);
        assert_eq!(B.Progress(Start + Duration::from_secs(15))["Half"], true);
        assert_eq!(B.Charge(Start, P.Time, false), Err(Refusal::Exhausted));
        assert_eq!(B.Check(&P, Start + P.Time), Err(Refusal::Exhausted));
        for I in 1..=3 {
            B.Charge(Start, Duration::ZERO, false).unwrap();
            assert_eq!(B.Progress(Start)["Half"], I >= 2);
        }
        assert_eq!(B.Check(&P, Start), Err(Refusal::Exhausted));
        let mut Other = Control::New(P.clone(), Start);
        Other.Charge(Start, Duration::ZERO, true).unwrap();
        assert_eq!(Other.Check(&P, Start), Err(Refusal::Exhausted));
        assert_eq!(
            Other.Check(&Policy::Read(&Part(json!({}))).unwrap(), Start),
            Err(Refusal::Changed)
        );
    }
}
