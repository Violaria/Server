//! A probe is tied to a single authenticated stream. Unlike a normal call
//! it must never be replayed on a replacement connection.
use super::*;
use ArmillaryServerPorts::Sandboxes::Unconfirmed;

#[derive(Clone, Copy, PartialEq)]
pub enum DeviceChannel {
    Ordinary,
    Dedicated,
}

impl DeviceChannel {
    pub(super) fn Key(self, Caller: &Caller) -> Result<Option<&str>> {
        if self == Self::Ordinary {
            return Ok(None);
        }
        Caller.RequireScope(&Scope::DevicesConnect)?;
        match Caller {
            Caller::Principal {
                KeyId: Some(Key), ..
            } => Ok(Some(Key)),
            _ => Err(Unconfirmed()),
        }
    }
}

pub(super) struct Probe {
    pub(super) Id: String,
    pub(super) Complete: oneshot::Sender<DeviceReply>,
}

pub(super) fn Described(Reply: &DeviceReply) -> bool {
    matches!(
        Reply,
        DeviceReply {
            Context: Some(_),
            Preview: None,
            Result: None,
            Fault: None,
            Running: None,
            Transfer: None,
            Shell: None,
            Shells: None,
        }
    )
}

pub(crate) struct Check<'a> {
    Devices: &'a Devices,
    Target: &'a SandboxIdentity,
    Number: u64,
    Id: String,
}

impl Check<'_> {
    pub(crate) fn Current(&self) -> bool {
        self.Devices
            .Lock()
            .get(&self.Target.DeviceId)
            .is_some_and(|Line| {
                Line.Dedicated.as_ref().is_some_and(|(Number, Key)| {
                    *Number == self.Number && *Key == self.Target.KeyId
                }) && Line.Heard.elapsed() < Silence
            })
    }
}

impl Drop for Check<'_> {
    fn drop(&mut self) {
        if let Some(Line) = self.Devices.Lock().get_mut(&self.Target.DeviceId)
            && Line.Probe.as_ref().is_some_and(|Probe| Probe.Id == self.Id)
        {
            Line.Probe = None;
        }
    }
}

impl Devices {
    pub(crate) async fn ProbeFolder<'a>(
        &'a self,
        Target: &'a SandboxIdentity,
        Path: String,
    ) -> Result<Check<'a>> {
        let Request = DeviceCall {
            Project: None,
            Id: Id(),
            Kind: DeviceCallKind::Describe,
            Path: Some(Path),
            Call: None,
            Preview: None,
        };
        let (Check, Reply) = self.SandboxCall(Target, Request).await?;
        if !Described(&Reply) {
            return Err(Unconfirmed());
        }
        Ok(Check)
    }
    pub(crate) fn SandboxIdle(&self, Device: &str) -> bool {
        self.Lock().get(Device).is_none_or(|Line| {
            Line.Pending.is_empty() && Line.Recalls.is_empty() && Line.Probe.is_none()
        })
    }

    pub(crate) async fn SandboxCall<'a>(
        &'a self,
        Target: &'a SandboxIdentity,
        Request: DeviceCall,
    ) -> Result<(Check<'a>, DeviceReply)> {
        let (Complete, Answer) = oneshot::channel();
        let Id = Request.Id.clone();
        let Number = {
            let mut Lines = self.Lock();
            let Line = Lines.get_mut(&Target.DeviceId).ok_or_else(Unconfirmed)?;
            let [(Number, _, Stream)] = Line.Streams.as_slice() else {
                return Err(Unconfirmed());
            };
            if !Line
                .Dedicated
                .as_ref()
                .is_some_and(|(Active, Key)| Active == Number && *Key == Target.KeyId)
                || Line.Heard.elapsed() >= Silence
                || Line.Probe.is_some()
            {
                return Err(Unconfirmed());
            }
            Stream.send(Request).map_err(|_| Unconfirmed())?;
            Line.Probe = Some(Probe {
                Id: Id.clone(),
                Complete,
            });
            *Number
        };
        let Check = Check {
            Devices: self,
            Target,
            Number,
            Id,
        };
        let Answer = tokio::time::timeout(Description, Answer)
            .await
            .map_err(|_| Unconfirmed())?
            .map_err(|_| Unconfirmed())?;
        if !Check.Current() {
            return Err(Unconfirmed());
        }
        Ok((Check, Answer))
    }
}
