//! A subscription exists only while the session's opted-in voice call is
//! live. Frames originate in authorized observations, never the viewer.
use ArmillaryProtocol::{ScreenModelSpeed, VersionRef};
use ArmillaryServerPorts::{
    Digest, Fault,
    Realtime::{Inbound, Viewport},
    Result,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

struct Recipient {
    Binding: VersionRef,
    Send: mpsc::WeakSender<Inbound>,
    Cadence: Duration,
    Last: Option<(Instant, String)>,
}
#[derive(Clone, Default)]
pub(crate) struct Subscriptions(Arc<Mutex<HashMap<String, Recipient>>>);
pub(crate) struct Subscription {
    Registry: Subscriptions,
    Session: String,
}
impl Drop for Subscription {
    fn drop(&mut self) {
        if let Ok(mut Entries) = self.Registry.0.lock() {
            Entries.remove(&self.Session);
        }
    }
}
impl Subscriptions {
    pub fn Subscribe(
        &self,
        Session: &str,
        Binding: &VersionRef,
        Speed: &ScreenModelSpeed,
        Send: &mpsc::Sender<Inbound>,
    ) -> Result<Subscription> {
        let Error = || {
            Fault::New(
                "Voice.Settings",
                "Screen forwarding is already active or unavailable",
            )
        };
        let mut Entries = self.0.lock().map_err(|_| Error())?;
        if Entries.contains_key(Session) {
            return Err(Error());
        }
        let Cadence = Duration::from_millis(match Speed {
            ScreenModelSpeed::Default => 500,
            ScreenModelSpeed::Fastest => 200,
        });
        Entries.insert(
            Session.into(),
            Recipient {
                Binding: Binding.clone(),
                Send: Send.downgrade(),
                Cadence,
                Last: None,
            },
        );
        Ok(Subscription {
            Registry: self.clone(),
            Session: Session.into(),
        })
    }

    pub fn Offer(
        &self,
        Session: &str,
        Grants: &[&VersionRef],
        Frame: &str,
        Reduced: &mut Option<Vec<u8>>,
        Now: Instant,
    ) -> Result<bool> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        self.Publish(Session, Grants, Frame, Now, || {
            ArmillaryDrivers::Capabilities::ReduceScreenImage(Frame)
                .map(|Bytes| STANDARD.encode(Reduced.insert(Bytes)))
        })
    }

    fn Publish(
        &self,
        Session: &str,
        Grants: &[&VersionRef],
        Frame: &str,
        Now: Instant,
        Encode: impl FnOnce() -> Result<String>,
    ) -> Result<bool> {
        let Lock = || {
            self.0
                .lock()
                .map_err(|_| Fault::New("Voice.Link", "Voice links are unavailable"))
        };
        let Digest = Digest(Frame.as_bytes());
        let Eligible = |Entry: &Recipient| {
            Grants.contains(&&Entry.Binding)
                && Entry.Last.as_ref().is_none_or(|(At, Prior)| {
                    Now.saturating_duration_since(*At) >= Entry.Cadence && Prior != &Digest
                })
        };
        let Some(Pipe) = Lock()?
            .get(Session)
            .filter(|Entry| Eligible(Entry))
            .and_then(|Entry| Entry.Send.upgrade())
        else {
            return Ok(false);
        };
        // Decode outside the global lock. Never enqueue on a replacement
        // connection or wait behind a backlog of earlier audio.
        let Ok(Permit) = Pipe.try_reserve() else {
            return Ok(false);
        };
        let Jpeg = Encode()?;
        let mut Entries = Lock()?;
        let Some(Entry) = Entries.get_mut(Session) else {
            return Ok(false);
        };
        if !Eligible(Entry)
            || !Entry
                .Send
                .upgrade()
                .is_some_and(|Current| Current.same_channel(&Pipe))
        {
            return Ok(false);
        }
        Permit.send(Inbound::Image(Viewport {
            Jpeg,
            Until: Now + Duration::from_secs(1),
        }));
        Entry.Last = Some((Now, Digest));
        Ok(true)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn RepeatedImagesAndExcessRateAreSuppressedBeforeEncoding() {
        for (Speed, Interval) in [
            (ScreenModelSpeed::Default, 500),
            (ScreenModelSpeed::Fastest, 200),
        ] {
            let Registry = Subscriptions::default();
            let Ref = VersionRef {
                Id: "live".into(),
                Revision: 1,
            };
            let (Tx, mut Rx) = mpsc::channel(1);
            let _Connection = Registry.Subscribe("view", &Ref, &Speed, &Tx).unwrap();
            let Now = Instant::now();
            let Send = |Frame: &str, Delta| {
                Registry
                    .Publish(
                        "view",
                        &[&Ref],
                        Frame,
                        Now + Duration::from_millis(Delta),
                        || Ok("synthetic".into()),
                    )
                    .unwrap()
            };
            assert!(Send("one", 0));
            assert!(!Send("two", Interval));
            let Message = Rx.try_recv().unwrap();
            assert!(!format!("{Message:?}").contains("synthetic"));
            assert!(!Send("two", Interval - 1));
            assert!(!Send("one", Interval));
            assert!(Send("two", Interval));
            assert!(matches!(Rx.try_recv(), Ok(Inbound::Image(_))));
        }
    }

    #[test]
    fn SharingRequiresTheSameSessionAndExactRevisionAndEndsWithTheConnection() {
        let Registry = Subscriptions::default();
        let Bind = VersionRef {
            Id: "live".into(),
            Revision: 3,
        };
        let Speed = ScreenModelSpeed::Default;
        let (Tx, mut Rx) = mpsc::channel(1);
        let Connection = Registry.Subscribe("first", &Bind, &Speed, &Tx).unwrap();
        assert!(Registry.Subscribe("first", &Bind, &Speed, &Tx).is_err());
        let Probe = |Session: &str, Refs: &[&VersionRef]| {
            Registry.Offer(Session, Refs, "invalid", &mut None, Instant::now())
        };
        assert!(!Probe("other", &[&Bind]).unwrap());
        assert!(!Probe("first", &[]).unwrap());
        assert!(
            !Probe(
                "first",
                &[&VersionRef {
                    Id: "live".into(),
                    Revision: 4
                }]
            )
            .unwrap()
        );
        assert!(Probe("first", &[&Bind]).is_err());
        assert!(Rx.try_recv().is_err());
        drop(Connection);
        assert!(!Probe("first", &[&Bind]).unwrap());
        drop(Tx);
        assert!(matches!(
            Rx.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
    }
}
