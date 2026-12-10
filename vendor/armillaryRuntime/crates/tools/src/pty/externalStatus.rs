//! Incrementally reads advisory OSC 7501 reports from the holder's output.
use armillaryProtocol::{
    ExternalTerminalState, ExternalTerminalStatus, LIMIT_EXTERNAL_TERMINAL_STATUS_BYTES,
};

#[derive(Default)]
enum Frame {
    #[default]
    Text,
    Escape,
    Osc {
        buffer: Vec<u8>,
        escape: bool,
        overflow: bool,
    },
}

#[derive(Default)]
pub(super) struct ExternalStatus {
    frame: Frame,
    pub report: Option<ExternalTerminalStatus>,
}

impl ExternalStatus {
    pub fn consume(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            match &mut self.frame {
                Frame::Text if byte == 27 => self.frame = Frame::Escape,
                Frame::Text => {}
                Frame::Escape if byte == b']' => {
                    self.frame = Frame::Osc {
                        buffer: vec![],
                        escape: false,
                        overflow: false,
                    }
                }
                Frame::Escape if byte != 27 => self.frame = Frame::Text,
                Frame::Escape => {}
                Frame::Osc {
                    buffer,
                    escape,
                    overflow,
                } => {
                    if byte == 7 || *escape && byte == b'\\' {
                        if !*overflow {
                            self.applyReport();
                        }
                        self.frame = Frame::Text;
                    } else if *escape {
                        // An interrupted OSC cannot contribute a partial report.
                        self.frame = if byte == b']' {
                            Frame::Osc {
                                buffer: vec![],
                                escape: false,
                                overflow: false,
                            }
                        } else {
                            Frame::Text
                        };
                    } else if byte == 27 {
                        *escape = true;
                    } else if buffer.len() < LIMIT_EXTERNAL_TERMINAL_STATUS_BYTES as usize {
                        buffer.push(byte);
                    } else {
                        *overflow = true;
                    }
                }
            }
        }
    }

    fn applyReport(&mut self) {
        let Frame::Osc { buffer, .. } = &self.frame else {
            return;
        };
        let Some(raw) = std::str::from_utf8(buffer)
            .ok()
            .and_then(|text| text.strip_prefix("7501;"))
        else {
            return;
        };
        let mut state = None;
        let mut application = None;
        for entry in raw.split(':') {
            if let Some(value) = entry.strip_prefix("state=")
                && state.replace(value).is_some()
            {
                return;
            }
            if let Some(value) = entry.strip_prefix("app=") {
                application = Some(value);
            }
        }
        let state = match state {
            Some("idle") => ExternalTerminalState::Idle,
            Some("working") => ExternalTerminalState::Working,
            Some("done") => ExternalTerminalState::Done,
            Some("blocked") => ExternalTerminalState::Blocked,
            Some("error") => ExternalTerminalState::Error,
            Some("clear") => {
                self.report = None;
                return;
            }
            _ => return,
        };
        let application = application
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= 64
                    && value.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-')
                    })
            })
            .map(str::to_owned);
        self.report = Some(ExternalTerminalStatus {
            source: "reported".into(),
            state,
            application,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitStatusAndClearAreAdvisory() {
        let mut observer = ExternalStatus::default();
        for byte in b"\x1b]7501;state=working:app=probe-agent\x1b\\" {
            observer.consume(&[*byte]);
        }
        assert_eq!(
            observer.report.as_ref().unwrap().state,
            ExternalTerminalState::Working
        );
        assert_eq!(observer.report.as_ref().unwrap().source, "reported");
        assert_eq!(
            observer.report.as_ref().unwrap().application.as_deref(),
            Some("probe-agent")
        );
        observer.consume(b"\x1b]7501;state=clear\x07");
        assert_eq!(observer.report, None);
    }

    #[test]
    fn oversizedConflictingAndUnrelatedReportsAreIgnored() {
        let mut observer = ExternalStatus::default();
        observer.consume(b"\x1b]750;state=working\x07\x1b]7501;state=working:state=done\x07");
        observer.consume(b"\x1b]7501;state=working:msg=");
        observer.consume(&vec![b'x'; LIMIT_EXTERNAL_TERMINAL_STATUS_BYTES as usize]);
        observer.consume(b"\x07");
        assert_eq!(observer.report, None);
        observer.consume(b"\x1b]7501;state=blocked:app=*\x07");
        assert_eq!(
            observer.report.as_ref().unwrap().state,
            ExternalTerminalState::Blocked
        );
        assert_eq!(observer.report.unwrap().application, None);
    }
}
