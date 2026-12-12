//! Incrementally reads advisory OSC 7501 reports from the holder's output.
use ArmillaryProtocol::{
    ExternalTerminalState, ExternalTerminalStatus, LimitExternalTerminalStatusBytes,
};

#[derive(Default)]
enum Frame {
    #[default]
    Text,
    Escape,
    Osc {
        Buffer: Vec<u8>,
        Escape: bool,
        Overflow: bool,
    },
}

#[derive(Default)]
pub(super) struct ExternalStatus {
    Frame: Frame,
    pub Report: Option<ExternalTerminalStatus>,
}

impl ExternalStatus {
    pub fn Consume(&mut self, Bytes: &[u8]) {
        for &Byte in Bytes {
            match &mut self.Frame {
                Frame::Text if Byte == 27 => self.Frame = Frame::Escape,
                Frame::Text => {}
                Frame::Escape if Byte == b']' => {
                    self.Frame = Frame::Osc {
                        Buffer: vec![],
                        Escape: false,
                        Overflow: false,
                    }
                }
                Frame::Escape if Byte != 27 => self.Frame = Frame::Text,
                Frame::Escape => {}
                Frame::Osc {
                    Buffer,
                    Escape,
                    Overflow,
                } => {
                    if Byte == 7 || *Escape && Byte == b'\\' {
                        if !*Overflow {
                            self.ApplyReport();
                        }
                        self.Frame = Frame::Text;
                    } else if *Escape {
                        // An interrupted OSC cannot contribute a partial report.
                        self.Frame = if Byte == b']' {
                            Frame::Osc {
                                Buffer: vec![],
                                Escape: false,
                                Overflow: false,
                            }
                        } else {
                            Frame::Text
                        };
                    } else if Byte == 27 {
                        *Escape = true;
                    } else if Buffer.len() < LimitExternalTerminalStatusBytes as usize {
                        Buffer.push(Byte);
                    } else {
                        *Overflow = true;
                    }
                }
            }
        }
    }

    fn ApplyReport(&mut self) {
        let Frame::Osc { Buffer, .. } = &self.Frame else {
            return;
        };
        let Some(Raw) = std::str::from_utf8(Buffer)
            .ok()
            .and_then(|Text| Text.strip_prefix("7501;"))
        else {
            return;
        };
        let mut State = None;
        let mut Application = None;
        for Entry in Raw.split(':') {
            if let Some(Value) = Entry.strip_prefix("state=")
                && State.replace(Value).is_some()
            {
                return;
            }
            if let Some(Value) = Entry.strip_prefix("app=") {
                Application = Some(Value);
            }
        }
        let State = match State {
            Some("idle") => ExternalTerminalState::Idle,
            Some("working") => ExternalTerminalState::Working,
            Some("done") => ExternalTerminalState::Done,
            Some("blocked") => ExternalTerminalState::Blocked,
            Some("error") => ExternalTerminalState::Error,
            Some("clear") => {
                self.Report = None;
                return;
            }
            _ => return,
        };
        let Application = Application
            .filter(|Value| {
                !Value.is_empty()
                    && Value.len() <= 64
                    && Value.bytes().all(|Byte| {
                        Byte.is_ascii_alphanumeric() || matches!(Byte, b'_' | b'.' | b'-')
                    })
            })
            .map(str::to_owned);
        self.Report = Some(ExternalTerminalStatus {
            Source: "Reported".into(),
            State,
            Application,
        });
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn SplitStatusAndClearAreAdvisory() {
        let mut Observer = ExternalStatus::default();
        for Byte in b"\x1b]7501;state=working:app=probe-agent\x1b\\" {
            Observer.Consume(&[*Byte]);
        }
        assert_eq!(
            Observer.Report.as_ref().unwrap().State,
            ExternalTerminalState::Working
        );
        assert_eq!(Observer.Report.as_ref().unwrap().Source, "Reported");
        assert_eq!(
            Observer.Report.as_ref().unwrap().Application.as_deref(),
            Some("probe-agent")
        );
        Observer.Consume(b"\x1b]7501;state=clear\x07");
        assert_eq!(Observer.Report, None);
    }

    #[test]
    fn OversizedConflictingAndUnrelatedReportsAreIgnored() {
        let mut Observer = ExternalStatus::default();
        Observer.Consume(b"\x1b]750;state=working\x07\x1b]7501;state=working:state=done\x07");
        Observer.Consume(b"\x1b]7501;state=working:msg=");
        Observer.Consume(&vec![b'x'; LimitExternalTerminalStatusBytes as usize]);
        Observer.Consume(b"\x07");
        assert_eq!(Observer.Report, None);
        Observer.Consume(b"\x1b]7501;state=blocked:app=*\x07");
        assert_eq!(
            Observer.Report.as_ref().unwrap().State,
            ExternalTerminalState::Blocked
        );
        assert_eq!(Observer.Report.unwrap().Application, None);
    }
}
