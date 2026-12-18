use super::*;

/// A registry header name in the form a response carries.
fn HeaderName(Name: &str) -> Result<header::HeaderName> {
    header::HeaderName::from_bytes(Name.as_bytes())
        .map_err(|Error| Fault::New("Server.Header", format!("{Name}: {Error}")))
}

fn HeaderValue(Text: &str, Code: &str, Message: &str) -> Result<header::HeaderValue> {
    header::HeaderValue::from_str(Text).map_err(|_| Fault::New(Code, Message))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MediaQuery {
    Before: Option<String>,
}

pub(crate) async fn ListSessionMedia(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Query(Filter): Query<MediaQuery>,
) -> Api<MediaArtifactPage> {
    Ok(Json(
        Service
            .Host
            .ListSessionMedia(&Caller, &Session, Filter.Before.as_deref())
            .await?,
    ))
}

pub(crate) async fn ImportSessionAttachment(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Body: std::result::Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Api<ArtifactRef> {
    let ContentType = Headers
        .get(header::CONTENT_TYPE)
        .and_then(|Value| Value.to_str().ok());
    if !ContentType.is_some_and(|Value| Value.eq_ignore_ascii_case("application/octet-stream")) {
        return Err(Fault::New(
            "Attachment.ContentType",
            "Expected application/octet-stream",
        )
        .into());
    }
    let Bytes = Body.map_err(|Rejection| {
        if Rejection.status().as_u16() == FaultHttpStatus(&FaultClass::Limit) {
            Fault::New(
                "Attachment.Limit",
                "Media attachment exceeds its byte limit",
            )
        } else {
            Fault::New(
                "Attachment.Invalid",
                "Image attachment body could not be read",
            )
        }
    })?;
    Ok(Json(
        Service
            .Host
            .ImportSessionAttachment(&Caller, &Session, Bytes.to_vec())
            .await?,
    ))
}

pub(crate) async fn GetArtifact(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Artifact): RoutePath<String>,
    Query(Filter): Query<BTreeMap<String, String>>,
) -> std::result::Result<Response, ApiError> {
    let Session = Filter
        .get("SessionId")
        .ok_or_else(|| Fault::New("Artifact.OwnerRequired", "SessionId is required"))?;
    let (Reference, File) = Service
        .Sessions
        .OpenArtifact(&Caller, Session, &Artifact)
        .await?;
    let Content = VerifiedContent(File, Reference.Sha256.clone(), Reference.Id.clone());
    let mut Response = axum::body::Body::from_stream(Content).into_response();
    let Headers = Response.headers_mut();
    Headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue(&Reference.Size, "Artifact.Corrupt", "Invalid artifact size")?,
    );
    Headers.insert(
        HeaderName(HeaderContentSha256)?,
        HeaderValue(
            &Reference.Sha256,
            "Artifact.Corrupt",
            "Invalid artifact digest",
        )?,
    );
    Headers.insert(
        HeaderName(HeaderArtifactSession)?,
        HeaderValue(
            Session,
            "Artifact.OwnerRequired",
            "Invalid Session identity",
        )?,
    );
    Headers.insert(
        header::CONTENT_TYPE,
        HeaderValue(
            &Reference.MediaType,
            "Artifact.MediaType",
            "Invalid artifact media type",
        )?,
    );
    Headers.insert(
        header::CONTENT_DISPOSITION,
        header::HeaderValue::from_static("attachment"),
    );
    Ok(Response)
}
/// Bytes read from an artifact file per step.
const ArtifactChunk: usize = 64 * 1024;
/// Streams an artifact file while hashing it. Each chunk is held until the
/// next read, so the last one leaves only after the whole content matched
/// `sha256`; otherwise the stream fails and the response ends short of its
/// declared length.
fn VerifiedContent(
    File: tokio::fs::File,
    Sha256: String,
    Artifact: String,
) -> impl futures_util::Stream<Item = std::io::Result<axum::body::Bytes>> {
    use sha2::{Digest, Sha256};
    use tokio::io::AsyncReadExt;
    let Shared = (File, Sha256::new(), None::<axum::body::Bytes>, false);
    futures_util::stream::try_unfold(Shared, move |(mut File, mut Hasher, mut Held, Done)| {
        let Sha256 = Sha256.clone();
        let Artifact = Artifact.clone();
        async move {
            if Done {
                return Ok(None);
            }
            loop {
                let mut Chunk = vec![0; ArtifactChunk];
                let Read = File.read(&mut Chunk).await?;
                if Read == 0 {
                    if format!("{:x}", Hasher.finalize()) != Sha256 {
                        eprintln!(
                            "artifact.corrupt: content of {Artifact} differs from its digest"
                        );
                        return Err(std::io::Error::other("Artifact content differs"));
                    }
                    return Ok(Held.map(|Last| (Last, (File, Sha256::new(), None, true))));
                }
                Chunk.truncate(Read);
                Hasher.update(&Chunk);
                if let Some(Ready) = Held.replace(Chunk.into()) {
                    return Ok(Some((Ready, (File, Hasher, Held, false))));
                }
            }
        }
    })
}

pub(crate) async fn ImportTensor(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Data: axum::body::Bytes,
) -> Api<ArtifactRef> {
    if !Headers
        .get(header::CONTENT_TYPE)
        .is_some_and(|V| V == "application/octet-stream")
    {
        return Err(Fault::New(
            "Attachment.ContentType",
            "Expected application/octet-stream",
        )
        .into());
    }
    Ok(Json(
        Service.Host.ImportTensor(&Caller, &Session, &Data).await?,
    ))
}

pub(crate) async fn TrialCapability(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Body: Body,
) -> Api<CapabilityTrialResult> {
    let Value = Document(Body)?;
    ValidateDocument("CapabilityTrialRequest", &Value)
        .map_err(|_| Fault::New("Capability.Input", "Invalid capability trial request"))?;
    let Request = serde_json::from_value(Value)
        .map_err(|_| Fault::New("Capability.Input", "Invalid capability trial request"))?;
    Ok(Json(
        Service
            .Host
            .TrialCapability(&Caller, &Session, Request)
            .await?,
    ))
}
