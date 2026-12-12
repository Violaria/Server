use super::{Native, State::Shared, *};
use ArmillaryProtocol::{PtyOperation, PtyRequest, PtyState, PtyView};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{fs::File, sync::Arc, time::Duration};

pub(super) async fn Dispatch(
    Shared: &Arc<Shared>,
    Master: &Arc<File>,
    Request: PtyRequest,
) -> Result<PtyView> {
    if Request.Identity != Shared.State.lock().await.Identity {
        return Err(Fault("Pty.Identity"));
    }
    if let PtyOperation::Read(Read) = Request.Operation {
        let After = Read.After.parse().map_err(|_| Fault("Pty.Cursor"))?;
        let Changed = Shared.Changed.notified();
        tokio::pin!(Changed);
        Changed.as_mut().enable();
        let View = Shared.State.lock().await.View(After)?;
        if View.State != PtyState::Running
            || After.to_string() != View.NextCursor
            || Read.WaitMilliseconds == 0
        {
            return Ok(View);
        }
        tokio::select! {
            _ = Changed => {},
            _ = tokio::time::sleep(Duration::from_millis(Read.WaitMilliseconds)) => {},
        }
        return Shared.State.lock().await.View(After);
    }
    let _Mutation = Shared.Mutations.lock().await;
    let Operation = Request.Operation;
    if matches!(Operation, PtyOperation::Stop(_)) {
        let mut State = Shared.State.lock().await;
        if State.Terminal == PtyState::Running {
            State.CancelRequested = true;
            Shared.Cancel.cancel();
        }
        return State.View(State.End);
    }
    let Sequence = match &Operation {
        PtyOperation::Input(Input) => &Input.Sequence,
        PtyOperation::Resize(Resize) => &Resize.Sequence,
        PtyOperation::Cancel(Cancel) => &Cancel.Sequence,
        PtyOperation::Read(_) | PtyOperation::Stop(_) => {
            unreachable!("Unsequenced operations handled above")
        }
    }
    .parse::<u64>()
    .map_err(|_| Fault("Pty.Sequence"))?;
    let Digest = Digest(
        &ArmillaryServerPorts::StableJson::ToVec(&serde_json::json!(Operation))
            .map_err(|_| Fault("Pty.Request"))?,
    );
    {
        let State = Shared.State.lock().await;
        if Sequence == State.Applied
            && let Some((Previous, Reply)) = &State.Last
        {
            return if Previous == &Digest {
                Reply.clone()
            } else {
                Err(Fault("Pty.Sequence"))
            };
        }
        if Some(Sequence) != State.Applied.checked_add(1) {
            return Err(Fault("Pty.Sequence"));
        }
        if State.Terminal != PtyState::Running || State.CancelRequested || State.FaultCode.is_some()
        {
            return Err(Fault("Pty.Ended"));
        }
    }
    let Outcome = Apply(Shared, Master, Operation).await;
    let mut State = Shared.State.lock().await;
    State.Applied = Sequence;
    if let Err(Error) = &Outcome
        && Error.Code == "Pty.InputUnknown"
    {
        State.FaultCode = Some(Error.Code.clone());
        Shared.Cancel.cancel();
    }
    let Reply = Outcome.and_then(|()| State.View(State.End));
    State.Last = Some((Digest, Reply.clone()));
    Shared.Changed.notify_waiters();
    Reply
}

async fn Apply(Shared: &Shared, Master: &Arc<File>, Operation: PtyOperation) -> Result<()> {
    match Operation {
        PtyOperation::Input(Input) => {
            let Bytes = STANDARD
                .decode(Input.Data)
                .map_err(|_| Fault("Pty.Request"))?;
            if Bytes.is_empty() || Bytes.len() > ArmillaryProtocol::LimitPtyInputBytes as usize {
                return Err(Fault("Pty.InputLimit"));
            }
            Native::Write(Master.clone(), Bytes).await
        }
        PtyOperation::Resize(Resize) => {
            Native::Resize(Master, &Resize.Size)?;
            Shared.State.lock().await.Size = Resize.Size;
            Ok(())
        }
        PtyOperation::Cancel(_) => {
            Shared.State.lock().await.CancelRequested = true;
            Shared.Cancel.cancel();
            Ok(())
        }
        PtyOperation::Read(_) | PtyOperation::Stop(_) => {
            unreachable!("Unsequenced operations handled before mutation")
        }
    }
}
