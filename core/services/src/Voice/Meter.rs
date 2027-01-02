//! How long a connection listens. The client hears of the allowance once half
//! of it is used; at its end the microphone closes and the connection settles.
use super::*;
use crate::Jobs::Allowance::{Exhausted, Half, Spent};
use ArmillaryStore::ScreenActivity;
use std::time::{Duration, Instant};

/// How often an open connection is counted.
const Interval: Duration = Duration::from_secs(15);

/// The open connections by Session, for those who end them from elsewhere.
#[derive(Default)]
pub(crate) struct Voices(std::sync::Mutex<Vec<(String, String, CancellationToken)>>);
impl Voices {
    fn Open(&self, Session: &str, Name: &str) -> CancellationToken {
        let Token = CancellationToken::new();
        let Entry = (Session.to_owned(), Name.to_owned(), Token.clone());
        ArmillaryServerPorts::RecoverLock(&self.0).push(Entry);
        Token
    }
    fn Close(&self, Name: &str) {
        ArmillaryServerPorts::RecoverLock(&self.0).retain(|(_, Other, _)| Other != Name);
    }
    /// The connections of a Session take no further speech and settle.
    pub(crate) fn End(&self, Session: &str) {
        for (Other, _, Token) in ArmillaryServerPorts::RecoverLock(&self.0).iter() {
            if Other == Session {
                Token.cancel();
            }
        }
    }
}

impl Connection {
    /// The client's messages, until they end or the allowance does.
    pub(super) async fn Metered(
        self: &Arc<Self>,
        Inbound: mpsc::Receiver<VoiceInbound>,
    ) -> Result<mpsc::Receiver<VoiceInbound>> {
        let Allowance = self
            .Host
            .Store
            .ScreenAllowance(self.Caller.Owner(), &self.Session)
            .await?;
        if let Some(Use) = Allowance.filter(Spent) {
            return Err(Exhausted(&Use));
        }
        let (Forward, Metered) = mpsc::channel(256);
        self.Host.Tasks.spawn(self.clone().Listen(Inbound, Forward));
        Ok(Metered)
    }
    async fn Listen(
        self: Arc<Self>,
        mut Inbound: mpsc::Receiver<VoiceInbound>,
        Forward: mpsc::Sender<VoiceInbound>,
    ) {
        let mut Since = Instant::now();
        let mut Told = false;
        let mut Ticks = tokio::time::interval(Interval);
        Ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let Ended = self.Host.Voices.Open(&self.Session, &self.Name);
        let Spent = loop {
            tokio::select! {
                () = Ended.cancelled() => break false,
                Message = Inbound.recv() => {
                    let Some(Message) = Message else { break false };
                    if Forward.send(Message).await.is_err() {
                        break false;
                    }
                }
                () = Forward.closed() => break false,
                _ = Ticks.tick() => {
                    if self.Count(&mut Since, &mut Told).await {
                        break true;
                    }
                }
            }
        };
        drop(Forward);
        self.Host.Voices.Close(&self.Name);
        if !Spent {
            self.Count(&mut Since, &mut Told).await;
        }
    }
    /// Adds the time since the last count and says whether the allowance ended.
    async fn Count(&self, Since: &mut Instant, Told: &mut bool) -> bool {
        let (Store, Owner) = (&self.Host.Store, self.Caller.Owner());
        let Now = Instant::now();
        let Counted = Store
            .ChargeScreenTime(Owner, &self.Session, ScreenActivity::Listen, Now - *Since)
            .await;
        let Use = match Counted {
            Ok(()) => {
                *Since = Now;
                Store.ScreenAllowance(Owner, &self.Session).await
            }
            Err(Error) => Err(Error),
        };
        let Use = match Use {
            Ok(Some(Use)) if Half(&Use) => Use,
            Ok(_) => return false,
            Err(Error) => {
                eprintln!("Listening time was not counted: {}", Error.Code);
                return false;
            }
        };
        let Ended = Spent(&Use);
        if Ended || !*Told {
            *Told = true;
            let mut Notice = Frame(VoiceHostFrameType::Allowance);
            Notice.Allowance = Some(Use);
            self.Tell(VoiceOutbound::Frame(Box::new(Notice))).await;
        }
        Ended
    }
}
