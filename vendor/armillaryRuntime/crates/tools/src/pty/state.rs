use super::{externalStatus::ExternalStatus, *};
use armillaryProtocol::{PtyState, PtyView};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

pub(super) struct State {
    pub identity: PtyIdentity,
    pub terminal: PtyState,
    pub size: PtySize,
    pub bytes: VecDeque<u8>,
    externalStatus: ExternalStatus,
    pub end: u64,
    pub limit: usize,
    pub applied: u64,
    pub last: Option<(String, Result<PtyView>)>,
    pub cancelRequested: bool,
    pub exitCode: Option<u64>,
    pub signal: Option<u64>,
    pub faultCode: Option<String>,
}

pub(super) struct Shared {
    pub state: Mutex<State>,
    pub mutations: Mutex<()>,
    pub changed: Notify,
    pub cancel: CancellationToken,
    pub finished: CancellationToken,
}

impl Shared {
    pub fn new(identity: PtyIdentity, size: PtySize, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                identity,
                terminal: PtyState::Running,
                size,
                bytes: VecDeque::new(),
                externalStatus: ExternalStatus::default(),
                end: 0,
                limit,
                applied: 0,
                last: None,
                cancelRequested: false,
                exitCode: None,
                signal: None,
                faultCode: None,
            }),
            mutations: Mutex::new(()),
            changed: Notify::new(),
            cancel: CancellationToken::new(),
            finished: CancellationToken::new(),
        })
    }
}

impl State {
    pub fn append(&mut self, bytes: &[u8]) -> Result<()> {
        self.end = self
            .end
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| fault("pty.output"))?;
        self.externalStatus.consume(bytes);
        self.bytes.extend(bytes);
        let evicted = self.bytes.len().saturating_sub(self.limit);
        self.bytes.drain(..evicted);
        Ok(())
    }

    pub fn view(&self, after: u64) -> Result<PtyView> {
        if after > self.end {
            return Err(fault("pty.cursor"));
        }
        let oldest = self.end - self.bytes.len() as u64;
        let first = after.max(oldest);
        let bytes: Vec<u8> = self
            .bytes
            .iter()
            .skip((first - oldest) as usize)
            .copied()
            .collect();
        Ok(PtyView {
            identity: self.identity.clone(),
            state: self.terminal.clone(),
            size: self.size.clone(),
            firstCursor: first.to_string(),
            nextCursor: self.end.to_string(),
            data: STANDARD.encode(bytes),
            gap: after < oldest,
            appliedSequence: self.applied.to_string(),
            cancelRequested: self.cancelRequested,
            exitCode: self.exitCode,
            signal: self.signal,
            faultCode: self.faultCode.clone(),
            externalStatus: self.externalStatus.report.clone(),
        })
    }
}
