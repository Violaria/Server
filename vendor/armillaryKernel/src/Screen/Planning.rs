use ArmillaryProtocol::{
    ScreenAction, ScreenCatalog, ScreenComponent, ScreenConfiguration, ScreenRole,
};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Missing {
    InvalidConfiguration,
    Timeout,
    Source,
    Input,
    Extra,
    Touch,
    Pointer,
    PositionFeedback,
    Keyboard,
    Wheel,
    Buttons,
    DoubleClick,
    GestureDuration,
    Applications,
    Clipboard,
    InputMethod,
    Calibration,
    Target,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Positioning {
    Touch,
    Absolute,
    Relative,
}

// Keep discovery and planning symmetric when adding a new scalar capability.
macro_rules! capabilities {
    ($($Field:ident:$Type:ty),* $(,)?)=>{
        #[derive(Default,Clone,Debug,PartialEq,Eq)]
        pub struct Capabilities{
            $(pub $Field:$Type,)*
            pub Layouts:Vec<String>,
            pub ConsumerKeys:Vec<String>,
        }
        impl Capabilities{
            fn Read(List:&[ArmillaryProtocol::ScreenCapability])->Result<Self,Missing>{
                let mut Output=Self::default();
                for C in List {
                    match C.Name.as_str(){
                        $(stringify!($Field)=>Output.$Field=C.Value.parse().map_err(|_|Missing::InvalidConfiguration)?,)*
                        "Layouts"=>Output.Layouts=C.Value.split(',').map(str::to_owned).collect(),
                        "ConsumerKeys"=>Output.ConsumerKeys=C.Value.split(',').map(str::to_owned).collect(),
                        _=>{}
                    }
                }
                Ok(Output)
            }
            pub fn Describe(&self)->Vec<ArmillaryProtocol::ScreenCapability>{
                let mut List=Vec::new();
                let mut Add=|Name:&str,Value:String|{
                    List.push(ArmillaryProtocol::ScreenCapability{Name:Name.into(),Value});
                };
                $(if self.$Field!=<$Type>::default(){ Add(stringify!($Field),self.$Field.to_string()); })*
                for (Name,Values) in [("Layouts",&self.Layouts),("ConsumerKeys",&self.ConsumerKeys)]{
                    if !Values.is_empty(){Add(Name,Values.join(","));}
                }
                List
            }
        }
    };
}
capabilities! {
    AsciiText: bool,
    DoubleClick: bool,
    KeyboardKeys: u8,
    Contacts: u8,
    TouchRange: u32,
    CalibrationPending: bool,
    CalibrationFeedback: bool,
    AbsoluteRange: u32,
    RelativeRange: u32,
    Buttons: u8,
    Wheel: bool,
    LedReadback: bool,
    Descriptors: bool,
    HardwareReset: bool,
    Indicator: bool,
    ReportsPerSecond: u32,
    PositionFeedback: bool,
    Audio: bool,
    Clipboard: bool,
    InputMethod: bool,
    ControlTree: bool,
    Applications: bool,
    ResetTimeoutMs: u32,
    Overlay: bool,
    OperatorTouch: bool,
    Width: u32,
    Height: u32,
    FramesPerSecond: u32,
    MinimumHoldMs: u32,
    MaximumHoldMs: u32,
}
impl Capabilities {
    // Legacy gestures and drivers that use the same bridge share a single
    // source for the wire limits. Other drivers declare their own range.
    pub fn BridgeGesture() -> Self {
        static Bounds: std::sync::LazyLock<(u32, u32)> = std::sync::LazyLock::new(|| {
            let Schema: serde_json::Value =
                serde_json::from_str(ArmillaryProtocol::ProtocolSchema).expect("Bundled protocol");
            let Hold = &Schema["$defs"]["PhoneGesture"]["properties"]["HoldMs"];
            let Get = |Key: &str| {
                Hold[Key]
                    .as_u64()
                    .and_then(|V| u32::try_from(V).ok())
                    .expect("PhoneGesture hold limit")
            };
            (Get("minimum"), Get("maximum"))
        });
        Self {
            MinimumHoldMs: Bounds.0,
            MaximumHoldMs: Bounds.1,
            ..Self::default()
        }
    }
    pub fn CheckDuration(&self, Ms: u64) -> Result<u64, Missing> {
        if Ms < u64::from(self.MinimumHoldMs)
            || (self.MaximumHoldMs > 0 && Ms > u64::from(self.MaximumHoldMs))
        {
            return Err(Missing::GestureDuration);
        }
        Ok(Ms)
    }
    pub fn Position(&self, Picture: &Self) -> Result<Positioning, Missing> {
        if self.Contacts > 0 && self.TouchRange > 0 && !self.CalibrationPending {
            return Ok(Positioning::Touch);
        }
        if self.AbsoluteRange > 0 && !self.CalibrationPending {
            return Ok(Positioning::Absolute);
        }
        if self.CalibrationPending && (self.RelativeRange == 0 || !Picture.PositionFeedback) {
            return Err(Missing::Calibration);
        }
        if self.RelativeRange == 0 {
            return Err(Missing::Pointer);
        }
        if !Picture.PositionFeedback {
            return Err(Missing::PositionFeedback);
        }
        Ok(Positioning::Relative)
    }
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Method {
    Position(Positioning),
    Keyboard,
    Consumer,
    Clipboard,
    InputMethod,
    Application,
    Passive,
}
#[derive(Default, Clone)]
pub struct Equipment {
    pub Source: Capabilities,
    pub Input: Capabilities,
    pub Extras: Vec<Capabilities>,
}
impl Equipment {
    pub fn Plan(&self, Action: &ScreenAction) -> Result<Method, Missing> {
        let Input = &self.Input;
        use ScreenAction::*;
        let Hold = match Action {
            Drag(A) => Some(A.DurationMs),
            LongPress(A) => Some(A.DurationMs),
            Touch(A) => Some(A.DurationMs),
            _ => None,
        };
        if let Some(Ms) = Hold {
            Input.CheckDuration(Ms)?;
        }
        let Point = || Input.Position(&self.Source).map(Method::Position);
        let Pointer = || {
            let mut Mouse = Input.clone();
            Mouse.Contacts = 0;
            Mouse.Position(&self.Source).map(Method::Position)
        };
        match Action {
            Click(A) => self.Button(&A.Button),
            DoubleClick(_) if !Input.DoubleClick => Err(Missing::DoubleClick),
            DoubleClick(A) => self.Button(&A.Button),
            Drag(A) => self.Button(&A.Button),
            Move(_) => Pointer(),
            LongPress(_) => self.Button(&ArmillaryProtocol::ScreenButton::Left),
            Scroll(_) if Input.Wheel => Pointer(),
            Scroll(_) => Err(Missing::Wheel),
            Touch(A) if A.Contacts.len() > usize::from(Input.Contacts) || Input.TouchRange == 0 => {
                Err(Missing::Touch)
            }
            Touch(_) if Input.CalibrationPending => Err(Missing::Calibration),
            Touch(_) => Point(),
            Key(A)
                if A.Name
                    .as_ref()
                    .is_some_and(|N| Input.ConsumerKeys.contains(N)) =>
            {
                Ok(Method::Consumer)
            }
            Key(_) if Input.KeyboardKeys > 0 => Ok(Method::Keyboard),
            Key(_) => Err(Missing::Keyboard),
            Type(A)
                if (Input.AsciiText || Input.KeyboardKeys > 0)
                    && A.Text.bytes().all(|B| (32..=126).contains(&B)) =>
            {
                Ok(Method::Keyboard)
            }
            Type(_) if Input.Clipboard || self.Extras.iter().any(|E| E.Clipboard) => {
                Ok(Method::Clipboard)
            }
            Type(_) if Input.InputMethod || self.Extras.iter().any(|E| E.InputMethod) => {
                Ok(Method::InputMethod)
            }
            Type(_) => Err(Missing::InputMethod),
            Open(_) if self.Extras.iter().any(|E| E.Applications) => Ok(Method::Application),
            Open(_) => Err(Missing::Applications),
            Wait(_) | Say(_) | Done(_) => Ok(Method::Passive),
        }
    }
    fn Button(&self, B: &ArmillaryProtocol::ScreenButton) -> Result<Method, Missing> {
        use ArmillaryProtocol::ScreenButton::*;
        let mut Input = self.Input.clone();
        if *B != Left {
            Input.Contacts = 0
        }
        let Count = match B {
            Left => 1,
            Right => 2,
            Middle => 3,
            X1 => 4,
            X2 => 5,
        };
        let Position = Input.Position(&self.Source)?;
        if Position != Positioning::Touch && Input.Buttons < Count {
            return Err(Missing::Buttons);
        }
        Ok(Method::Position(Position))
    }
}

impl Equipment {
    pub fn Select(Catalog: &ScreenCatalog, Config: &ScreenConfiguration) -> Result<Self, Missing> {
        let Lookup = |Role: ScreenRole, Part: &ScreenComponent| {
            let Item = Catalog
                .Items
                .iter()
                .find(|I| I.Role == Role && I.Driver == Part.Driver && I.Endpoint == Part.Endpoint)
                .ok_or(Missing::InvalidConfiguration)?;
            Capabilities::Read(&Item.Capabilities)
        };
        Ok(Self {
            Source: Lookup(ScreenRole::Source, &Config.Source)?,
            Input: Lookup(ScreenRole::Input, &Config.Input)?,
            Extras: Config
                .Extras
                .iter()
                .map(|E| Lookup(ScreenRole::Extra, E))
                .collect::<Result<_, _>>()?,
        })
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn RoundTripCapabilitiesAndEnforceOnlyDeclaredDurations() {
        let mut Gear = Equipment {
            Input: Capabilities {
                MinimumHoldMs: 40,
                MaximumHoldMs: 300,
                Contacts: 1,
                TouchRange: 200,
                AsciiText: true,
                ConsumerKeys: vec!["Back".into()],
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(
            Capabilities::Read(&Gear.Input.Describe()).unwrap(),
            Gear.Input
        );
        let Press = |Ms| {
            serde_json::from_value(
                serde_json::json!({"Kind":"LongPress","DurationMs":Ms,"Point":{"X":2,"Y":3}}),
            )
            .unwrap()
        };
        for Ms in [39, 301] {
            assert_eq!(Gear.Plan(&Press(Ms)), Err(Missing::GestureDuration));
        }
        for Ms in [40, 300] {
            assert!(Gear.Plan(&Press(Ms)).is_ok());
        }
        Gear.Input.MaximumHoldMs = 0;
        assert!(Gear.Plan(&Press(2500)).is_ok());
    }
    #[test]
    fn UncalibratedAbsoluteInputFallsBackOnlyToMeasuredRelativeMotion() {
        let mut Input = Capabilities {
            AbsoluteRange: 4095,
            RelativeRange: 127,
            CalibrationPending: true,
            ..Default::default()
        };
        let Blind = Capabilities::default();
        let Seeing = Capabilities {
            PositionFeedback: true,
            ..Default::default()
        };
        assert_eq!(Input.Position(&Blind), Err(Missing::Calibration));
        assert_eq!(Input.Position(&Seeing), Ok(Positioning::Relative));
        Input.CalibrationPending = false;
        assert_eq!(Input.Position(&Blind), Ok(Positioning::Absolute));
    }
}
