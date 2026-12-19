use super::*;
use ArmillaryProtocol::Mobile::{Answer, Request};
use ArmillaryServerPorts::MobileCall;

pub(crate) enum Outcome {
    Reply(Box<Answer>),
    Offline,
    Cancelled,
    Lost,
}

pub(crate) async fn Send(
    Store: &Store,
    Cancel: &CancellationToken,
    Node: &str,
    Request: Request,
) -> Outcome {
    if Cancel.is_cancelled() {
        return Outcome::Cancelled;
    }
    let Some(Link) = Store.MobileSender(Node) else {
        return Outcome::Offline;
    };
    let (Reply, Answer) = tokio::sync::oneshot::channel();
    if Link.try_send(MobileCall { Request, Reply }).is_err() {
        return Outcome::Offline;
    }
    tokio::select! {
        Reply=Answer=>Reply.map_or(Outcome::Lost, |Answer| Outcome::Reply(Box::new(Answer))),
        _=Cancel.cancelled()=>Outcome::Cancelled,
        _=tokio::time::sleep(Duration::from_secs(LimitPhoneLeaseSeconds/2))=>Outcome::Lost,
    }
}
