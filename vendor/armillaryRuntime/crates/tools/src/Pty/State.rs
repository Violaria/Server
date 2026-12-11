use super::{ExternalStatus::ExternalStatus, *};
use ArmillaryProtocol::{PtyState, PtyView};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

pub(super) struct State {
    pub Identity: PtyIdentity,
    pub Terminal: PtyState,
    pub Size: PtySize,
    pub Bytes: VecDeque<u8>,
    ExternalStatus: ExternalStatus,
    pub End: u64,
    pub Limit: usize,
    pub Applied: u64,
    pub Last: Option<(String, Result<PtyView>)>,
    pub CancelRequested: bool,
    pub ExitCode: Option<u64>,
    pub Signal: Option<u64>,
    pub FaultCode: Option<String>,
}

pub(super) struct Shared {
    pub State: Mutex<State>,
    pub Mutations: Mutex<()>,
    pub Changed: Notify,
    pub Cancel: CancellationToken,
    pub Finished: CancellationToken,
}

impl Shared {
    pub fn New(Identity: PtyIdentity, Size: PtySize, Limit: usize) -> Arc<Self> {
        Arc::new(Self {
            State: Mutex::new(State {
                Identity,
                Terminal: PtyState::Running,
                Size,
                Bytes: VecDeque::new(),
                ExternalStatus: ExternalStatus::default(),
                End: 0,
                Limit,
                Applied: 0,
                Last: None,
                CancelRequested: false,
                ExitCode: None,
                Signal: None,
                FaultCode: None,
            }),
            Mutations: Mutex::new(()),
            Changed: Notify::new(),
            Cancel: CancellationToken::new(),
            Finished: CancellationToken::new(),
        })
    }
}

impl State {
    pub fn Append(&mut self, Bytes: &[u8]) -> Result<()> {
        self.End = self
            .End
            .checked_add(Bytes.len() as u64)
            .ok_or_else(|| Fault("Pty.Output"))?;
        self.ExternalStatus.Consume(Bytes);
        self.Bytes.extend(Bytes);
        let Evicted = self.Bytes.len().saturating_sub(self.Limit);
        self.Bytes.drain(..Evicted);
        Ok(())
    }

    pub fn View(&self, After: u64) -> Result<PtyView> {
        if After > self.End {
            return Err(Fault("Pty.Cursor"));
        }
        let Oldest = self.End - self.Bytes.len() as u64;
        let First = After.max(Oldest);
        let Bytes: Vec<u8> = self
            .Bytes
            .iter()
            .skip((First - Oldest) as usize)
            .copied()
            .collect();
        Ok(PtyView {
            Identity: self.Identity.clone(),
            State: self.Terminal.clone(),
            Size: self.Size.clone(),
            FirstCursor: First.to_string(),
            NextCursor: self.End.to_string(),
            Data: STANDARD.encode(Bytes),
            Gap: After < Oldest,
            AppliedSequence: self.Applied.to_string(),
            CancelRequested: self.CancelRequested,
            ExitCode: self.ExitCode,
            Signal: self.Signal,
            FaultCode: self.FaultCode.clone(),
            ExternalStatus: self.ExternalStatus.Report.clone(),
        })
    }
}
