//! Read-only display. Never contacts the node's operator channel.
use super::*;
use ArmillaryProtocol::{PhoneResource, PhoneScreenFrame, PhoneState, Scope};
use ArmillaryServerCore::Caller;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::path::Path;

pub(super) fn Source<'a>(
    Service: &'a Service,
    Caller: &Caller,
    Resource: &PhoneResource,
) -> Option<&'a Path> {
    let Watch = Service.Config.PhoneWatches.get(&Resource.Phone.PhoneId)?;
    let Controller = Watch.Controllers
        && Caller.HasScope(&Scope::PhonesControl)
        && Caller.HasScope(&Scope::ApprovalsWrite);
    let Viewer = matches!(Caller, Caller::Principal { KeyId:Some(Key), .. } if Watch.ViewerKeys.contains(Key));
    (Caller.Owner() == Watch.Principal
        && (Controller || Viewer)
        && Watch.BindingRevision == Resource.BindingRevision
        && Resource.Binding == "Active"
        && matches!(
            Resource.Phone.State,
            PhoneState::Connected | PhoneState::Busy | PhoneState::Human
        ))
    .then_some(Watch.Socket.as_path())
}

#[cfg(unix)]
async fn Frame(Socket: &Path) -> Option<String> {
    use tokio::io::AsyncReadExt;
    const Limit: u64 = 512 * 1024;
    let Stream = tokio::net::UnixStream::connect(Socket).await.ok()?;
    let mut Bytes = Vec::new();
    let Size = Stream.take(Limit + 1).read_to_end(&mut Bytes).await.ok()?;
    (Size <= Limit as usize && Bytes.starts_with(&[255, 216, 255]) && Bytes.ends_with(&[255, 217]))
        .then(|| STANDARD.encode(Bytes))
}

#[cfg(not(unix))]
async fn Frame(_: &Path) -> Option<String> {
    None
}

pub(crate) async fn ReadPhoneScreen(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
) -> std::result::Result<Response, ApiError> {
    let Denied = || Fault::New("Phone.Denied", "Screen unavailable");
    let Current = Service.Workspace.PhoneResource(&Caller, &Id).await?;
    let Socket = Source(&Service, &Caller, &Current).ok_or_else(Denied)?;
    let Jpeg = tokio::time::timeout(Duration::from_secs(3), Frame(Socket))
        .await
        .ok()
        .flatten()
        .ok_or_else(|| Fault::New("Phone.Offline", "No screen frame"))?;
    let Live = Service.Workspace.PhoneResource(&Caller, &Id).await?;
    if Source(&Service, &Caller, &Live) != Some(Socket) {
        return Err(Denied().into());
    }
    Ok(PrivatePhone(PhoneScreenFrame {
        BindingRevision: Live.BindingRevision,
        Jpeg,
    }))
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn ScreenSocketOnlyReadsBoundedJpegFrames() {
    use tokio::{io::AsyncWriteExt, net::UnixListener};
    let Dir = tempfile::tempdir().unwrap();
    let Path = Dir.path().join("screen");
    let Socket = UnixListener::bind(&Path).unwrap();
    for (Bytes, Valid) in [
        (vec![255, 216, 255, 217], true),
        (vec![255, 216, 255], false),
        (b"https://control.example/".to_vec(), false),
        (
            [&[255, 216, 255][..], &vec![0; 524288], &[255, 217]].concat(),
            false,
        ),
    ] {
        let Send = async {
            let (mut Client, _) = Socket.accept().await.unwrap();
            if let Err(Error) = Client.write_all(&Bytes).await {
                // A reader may close an oversized frame before the final write.
                assert!(
                    !Valid
                        && matches!(
                            Error.kind(),
                            std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                        )
                );
            }
        };
        let (Received, _) = tokio::join!(Frame(&Path), Send);
        assert_eq!(Received.is_some(), Valid);
    }
}
