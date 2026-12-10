use super::{native, state::Shared, *};
use armillaryProtocol::{PtyOperation, PtyRequest, PtyState, PtyView};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{fs::File, sync::Arc, time::Duration};

pub(super) async fn dispatch(
    shared: &Arc<Shared>,
    master: &Arc<File>,
    request: PtyRequest,
) -> Result<PtyView> {
    if request.identity != shared.state.lock().await.identity {
        return Err(fault("pty.identity"));
    }
    if let PtyOperation::Read(read) = request.operation {
        let after = read.after.parse().map_err(|_| fault("pty.cursor"))?;
        let changed = shared.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let view = shared.state.lock().await.view(after)?;
        if view.state != PtyState::Running
            || after.to_string() != view.nextCursor
            || read.waitMilliseconds == 0
        {
            return Ok(view);
        }
        tokio::select! {
            _ = changed => {},
            _ = tokio::time::sleep(Duration::from_millis(read.waitMilliseconds)) => {},
        }
        return shared.state.lock().await.view(after);
    }
    let _mutation = shared.mutations.lock().await;
    let operation = request.operation;
    if matches!(operation, PtyOperation::Stop(_)) {
        let mut state = shared.state.lock().await;
        if state.terminal == PtyState::Running {
            state.cancelRequested = true;
            shared.cancel.cancel();
        }
        return state.view(state.end);
    }
    let sequence = match &operation {
        PtyOperation::Input(input) => &input.sequence,
        PtyOperation::Resize(resize) => &resize.sequence,
        PtyOperation::Cancel(cancel) => &cancel.sequence,
        PtyOperation::Read(_) | PtyOperation::Stop(_) => {
            unreachable!("Unsequenced operations handled above")
        }
    }
    .parse::<u64>()
    .map_err(|_| fault("pty.sequence"))?;
    let digest = digest(
        &armillaryCore::stableJson::toVec(&serde_json::json!(operation))
            .map_err(|_| fault("pty.request"))?,
    );
    {
        let state = shared.state.lock().await;
        if sequence == state.applied
            && let Some((previous, reply)) = &state.last
        {
            return if previous == &digest {
                reply.clone()
            } else {
                Err(fault("pty.sequence"))
            };
        }
        if Some(sequence) != state.applied.checked_add(1) {
            return Err(fault("pty.sequence"));
        }
        if state.terminal != PtyState::Running || state.cancelRequested || state.faultCode.is_some()
        {
            return Err(fault("pty.ended"));
        }
    }
    let outcome = apply(shared, master, operation).await;
    let mut state = shared.state.lock().await;
    state.applied = sequence;
    if let Err(error) = &outcome
        && error.code == "pty.inputUnknown"
    {
        state.faultCode = Some(error.code.clone());
        shared.cancel.cancel();
    }
    let reply = outcome.and_then(|()| state.view(state.end));
    state.last = Some((digest, reply.clone()));
    shared.changed.notify_waiters();
    reply
}

async fn apply(shared: &Shared, master: &Arc<File>, operation: PtyOperation) -> Result<()> {
    match operation {
        PtyOperation::Input(input) => {
            let bytes = STANDARD
                .decode(input.data)
                .map_err(|_| fault("pty.request"))?;
            if bytes.is_empty() || bytes.len() > armillaryProtocol::LIMIT_PTY_INPUT_BYTES as usize {
                return Err(fault("pty.inputLimit"));
            }
            native::write(master.clone(), bytes).await
        }
        PtyOperation::Resize(resize) => {
            native::resize(master, &resize.size)?;
            shared.state.lock().await.size = resize.size;
            Ok(())
        }
        PtyOperation::Cancel(_) => {
            shared.state.lock().await.cancelRequested = true;
            shared.cancel.cancel();
            Ok(())
        }
        PtyOperation::Read(_) | PtyOperation::Stop(_) => {
            unreachable!("Unsequenced operations handled before mutation")
        }
    }
}
