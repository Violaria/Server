//! A subscription exists only while the session's opted-in voice call is
//! live. Frames originate in authorized observations, never the viewer. The
//! model sees the computer screen last observed again when the person speaks
//! and when it asks.
use ArmillaryProtocol::{ScreenModelSpeed, VersionRef};
use ArmillaryServerPorts::{
    Digest, Fault,
    Principals::Caller,
    Realtime::{Inbound, Viewport},
    Result, SessionContext,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot, watch};

/// The computer screen a call is shown, and who may watch it.
pub(crate) struct Look {
    /// The person on the call, when no Run has looked at a screen yet.
    pub Caller: Option<Caller>,
    pub Context: SessionContext,
    pub Screen: String,
    pub Computer: String,
}
pub(crate) type Looked = watch::Receiver<Option<Arc<Look>>>;

/// Why a live call is shown the screen again.
pub(crate) enum Glance {
    /// The person is speaking, perhaps about what the screen shows.
    Spoken,
    /// The model asked, and goes on watching for this long.
    Asked {
        Watch: Duration,
        Answer: oneshot::Sender<Result<()>>,
    },
}

/// A picture this old may have left the model's conversation.
const Remembered: Duration = Duration::from_secs(60);
/// Grey levels one spot of two sketches may differ by without a change.
const Noise: u8 = 12;
/// The longer side of a phone's picture, and of a computer's with its small text.
const PhoneSide: u32 = 960;
const ComputerSide: u32 = 1568;

struct Shown {
    At: Instant,
    Digest: String,
    Sketch: Vec<u8>,
}
impl Shown {
    fn Resembles(&self, Sketch: &[u8]) -> bool {
        self.Sketch.len() == Sketch.len()
            && self
                .Sketch
                .iter()
                .zip(Sketch)
                .all(|(One, Other)| One.abs_diff(*Other) <= Noise)
    }
}

struct Recipient {
    Binding: VersionRef,
    Send: mpsc::WeakSender<Inbound>,
    Cadence: Duration,
    Last: Option<Shown>,
    Looked: watch::Sender<Option<Arc<Look>>>,
}
#[derive(Clone, Default)]
pub(crate) struct Subscriptions(Arc<Mutex<HashMap<String, Recipient>>>);
pub(crate) struct Subscription {
    Registry: Subscriptions,
    Session: String,
}
impl Subscription {
    /// Tells of each computer screen the Session's Runs observe.
    pub fn Looked(&self) -> Option<Looked> {
        let Entries = self.Registry.0.lock().ok()?;
        Some(Entries.get(&self.Session)?.Looked.subscribe())
    }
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
                Looked: watch::Sender::new(None),
            },
        );
        Ok(Subscription {
            Registry: self.clone(),
            Session: Session.into(),
        })
    }

    /// Notes which screen a Run observed, for a call that goes on watching it.
    pub fn Look(&self, Session: &str, Look: impl FnOnce() -> Look) {
        if let Ok(Entries) = self.0.lock()
            && let Some(Entry) = Entries.get(Session)
            && Entry.Looked.receiver_count() > 0
        {
            Entry.Looked.send_replace(Some(Arc::new(Look())));
        }
    }

    /// The Sessions whose call goes on watching a screen of this computer.
    pub fn Watching(&self, Computer: &str) -> Vec<String> {
        let Ok(Entries) = self.0.lock() else {
            return vec![];
        };
        let Watches = |Entry: &Recipient| {
            let Look = Entry.Looked.borrow();
            Look.as_ref().is_some_and(|Look| Look.Computer == Computer)
        };
        Entries
            .iter()
            .filter(|(_, Entry)| Watches(Entry))
            .map(|(Session, _)| Session.clone())
            .collect()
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
        self.Publish(Session, Some(Grants), Frame, Now, false, || {
            let Bytes = ArmillaryDrivers::Capabilities::ReduceScreenImage(Frame, PhoneSide)?;
            Ok((STANDARD.encode(Reduced.insert(Bytes)), vec![]))
        })
    }

    /// A computer's screen needs no grant of its own here: the recipe may
    /// watch it, and the person turned on sharing for this call. One that looks
    /// like the last is left out unless the model asked for it.
    pub fn Share(&self, Session: &str, Frame: &str, Asked: bool) -> Result<bool> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        self.Publish(Session, None, Frame, Instant::now(), Asked, || {
            let Bytes = ArmillaryDrivers::Capabilities::ReduceScreenImage(Frame, ComputerSide)?;
            let Sketch = ArmillaryDrivers::Capabilities::SketchScreenImage(&Bytes)?;
            Ok((STANDARD.encode(Bytes), Sketch))
        })
    }

    fn Publish(
        &self,
        Session: &str,
        Grants: Option<&[&VersionRef]>,
        Frame: &str,
        Now: Instant,
        Asked: bool,
        Encode: impl FnOnce() -> Result<(String, Vec<u8>)>,
    ) -> Result<bool> {
        let Lock = || {
            self.0
                .lock()
                .map_err(|_| Fault::New("Voice.Link", "Voice links are unavailable"))
        };
        let Digest = Digest(Frame.as_bytes());
        let Eligible = |Entry: &Recipient| {
            Grants.is_none_or(|Grants| Grants.contains(&&Entry.Binding))
                && (Asked
                    || Entry.Last.as_ref().is_none_or(|Last| {
                        Now.saturating_duration_since(Last.At) >= Entry.Cadence
                            && Last.Digest != Digest
                    }))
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
        let (Jpeg, Sketch) = Encode()?;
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
        if !Asked
            && !Sketch.is_empty()
            && Entry.Last.as_ref().is_some_and(|Last| {
                Now.saturating_duration_since(Last.At) < Remembered && Last.Resembles(&Sketch)
            })
        {
            return Ok(false);
        }
        Permit.send(Inbound::Image(Viewport {
            Jpeg,
            Close: Asked,
            Until: Now + Duration::from_secs(1),
        }));
        Entry.Last = Some(Shown {
            At: Now,
            Digest,
            Sketch,
        });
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
                        Some(&[&Ref]),
                        Frame,
                        Now + Duration::from_millis(Delta),
                        false,
                        || Ok(("synthetic".into(), vec![])),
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
    fn AScreenThatLooksTheSameIsShownAgainOnlyWhenAskedOrForgotten() {
        let Registry = Subscriptions::default();
        let Ref = VersionRef {
            Id: "live".into(),
            Revision: 1,
        };
        let (Tx, _Rx) = mpsc::channel(8);
        let _Connection = Registry
            .Subscribe("view", &Ref, &ScreenModelSpeed::Default, &Tx)
            .unwrap();
        let Now = Instant::now();
        let Send = |Frame: &str, Grey: u8, Seconds, Asked| {
            let At = Now + Duration::from_secs(Seconds);
            let Encode = || Ok((Frame.to_owned(), vec![100, Grey]));
            Registry
                .Publish("view", None, Frame, At, Asked, Encode)
                .unwrap()
        };
        assert!(Send("one", 100, 0, false));
        assert!(!Send("noise", 100 + Noise, 1, false));
        assert!(Send("noise", 100 + Noise, 1, true));
        assert!(Send("changed", 200, 2, false));
        assert!(!Send("still", 200, 61, false));
        assert!(Send("still", 200, 62, false));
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
        // A shared screen reaches the call of its own session only.
        assert!(!Registry.Share("other", "invalid", false).unwrap());
        assert!(Registry.Share("first", "invalid", false).is_err());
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
