//! A receipt is claimed atomically by its owner. Only a new claim may run a driver.
use std::future::Future;

pub enum Attempt<T, E> {
    Registered,
    Completed(T),
    NotExecuted(E),
    Unknown(E),
}

pub trait ReceiptPort<C: ?Sized>: Sync {
    type Reply;
    type Error;
    /// Recheck the authority for this identity and claim it in the same transaction.
    fn Begin(
        &self,
        Call: &C,
    ) -> impl Future<Output = Result<Attempt<Self::Reply, Self::Error>, Self::Error>> + Send;
    fn Record(
        &self,
        Call: &C,
        Reply: &Self::Reply,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

pub enum Outcome<T, M> {
    Replay(T),
    Executed { Result: T, Failure: M },
}

impl<T, M> Outcome<T, M> {
    pub fn IntoReply(self) -> T {
        match self {
            Self::Replay(Reply) | Self::Executed { Result: Reply, .. } => Reply,
        }
    }
}

/// The driver future is only polled after registration. Cancellation or a failed
/// record leaves the claim in place, so a later request cannot repeat an effect.
pub async fn Dispatch<C: ?Sized, P: ReceiptPort<C>, M>(
    Port: &P,
    Call: &C,
    Driver: impl Future<Output = Result<(P::Reply, M), P::Error>>,
) -> Result<Outcome<P::Reply, M>, P::Error> {
    match Port.Begin(Call).await? {
        Attempt::Registered => {}
        Attempt::Completed(Reply) => return Ok(Outcome::Replay(Reply)),
        Attempt::NotExecuted(Error) | Attempt::Unknown(Error) => return Err(Error),
    }
    let (Result, Failure) = Driver.await?;
    Port.Record(Call, &Result).await?;
    Ok(Outcome::Executed { Result, Failure })
}

#[cfg(test)]
mod Tests {
    use super::*;
    use std::sync::Mutex;

    struct Ledger(Mutex<Attempt<u32, &'static str>>);
    impl ReceiptPort<str> for Ledger {
        type Reply = u32;
        type Error = &'static str;
        async fn Begin(&self, _: &str) -> Result<Attempt<u32, Self::Error>, Self::Error> {
            let mut State = self.0.lock().unwrap();
            Ok(match *State {
                Attempt::Registered => {
                    *State = Attempt::Unknown("interrupted");
                    Attempt::Registered
                }
                Attempt::Completed(Reply) => Attempt::Completed(Reply),
                Attempt::NotExecuted(Error) => Attempt::NotExecuted(Error),
                Attempt::Unknown(Error) => Attempt::Unknown(Error),
            })
        }
        async fn Record(&self, Id: &str, Reply: &u32) -> Result<(), Self::Error> {
            if Id == "fail" {
                return Err("storage");
            }
            *self.0.lock().unwrap() = Attempt::Completed(*Reply);
            Ok(())
        }
    }

    async fn Never() -> Result<(u32, ()), &'static str> {
        panic!("A repeated or refused call reached the driver")
    }

    #[tokio::test]
    async fn OnlyNewAttemptsReachTheDriver() {
        let Port = Ledger(Mutex::new(Attempt::Registered));
        let First = Dispatch(&Port, "id", async {
            assert!(matches!(*Port.0.lock().unwrap(), Attempt::Unknown(_)));
            Ok((42, ()))
        })
        .await
        .unwrap();
        assert_eq!(First.IntoReply(), 42);
        assert!(matches!(
            Dispatch(&Port, "id", Never()).await,
            Ok(Outcome::Replay(42))
        ));
        let Denied = Ledger(Mutex::new(Attempt::NotExecuted("revoked")));
        assert!(matches!(
            Dispatch(&Denied, "id", Never()).await,
            Err("revoked")
        ));
    }

    #[tokio::test]
    async fn InterruptedAndUnrecordedAttemptsAreNeverRetried() {
        for Id in ["fail", "interrupted"] {
            let Port = Ledger(Mutex::new(Attempt::Registered));
            let First = Dispatch(&Port, Id, async {
                if Id == "fail" {
                    Ok((1, ()))
                } else {
                    Err("interrupted")
                }
            })
            .await;
            assert!(First.is_err());
            assert!(matches!(
                Dispatch(&Port, Id, Never()).await,
                Err("interrupted")
            ));
        }
    }
}
