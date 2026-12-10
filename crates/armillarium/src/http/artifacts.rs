use super::*;

/// A registry header name in the form a response carries.
fn headerName(name: &str) -> Result<header::HeaderName> {
    header::HeaderName::from_bytes(name.as_bytes())
        .map_err(|error| Fault::new("server.header", format!("{name}: {error}")))
}

fn headerValue(text: &str, code: &str, message: &str) -> Result<header::HeaderValue> {
    header::HeaderValue::from_str(text).map_err(|_| Fault::new(code, message))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MediaQuery {
    before: Option<String>,
}

pub(crate) async fn listSessionMedia(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    Query(query): Query<MediaQuery>,
) -> Api<MediaArtifactPage> {
    Ok(Json(
        service
            .host
            .listSessionMedia(&caller, &session, query.before.as_deref())
            .await?,
    ))
}

pub(crate) async fn importSessionAttachment(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    headers: HeaderMap,
    body: std::result::Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Api<ArtifactRef> {
    let contentType = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok());
    if !contentType.is_some_and(|value| value.eq_ignore_ascii_case("application/octet-stream")) {
        return Err(Fault::new(
            "attachment.contentType",
            "Expected application/octet-stream",
        )
        .into());
    }
    let bytes = body.map_err(|rejection| {
        if rejection.status().as_u16() == faultStatus(&FaultClass::Limit) {
            Fault::new(
                "attachment.limit",
                "Media attachment exceeds its byte limit",
            )
        } else {
            Fault::new(
                "attachment.invalid",
                "Image attachment body could not be read",
            )
        }
    })?;
    Ok(Json(
        service
            .host
            .importSessionAttachment(&caller, &session, bytes.to_vec())
            .await?,
    ))
}

pub(crate) async fn getArtifact(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(artifact): RoutePath<String>,
    Query(query): Query<BTreeMap<String, String>>,
) -> std::result::Result<Response, ApiError> {
    let session = query
        .get("sessionId")
        .ok_or_else(|| Fault::new("artifact.ownerRequired", "sessionId is required"))?;
    let (reference, file) = service
        .host
        .openArtifact(&caller, session, &artifact)
        .await?;
    let content = verifiedContent(file, reference.sha256.clone(), reference.id.clone());
    let mut response = axum::body::Body::from_stream(content).into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_LENGTH,
        headerValue(&reference.size, "artifact.corrupt", "Invalid artifact size")?,
    );
    headers.insert(
        headerName(HEADER_CONTENT_SHA256)?,
        headerValue(
            &reference.sha256,
            "artifact.corrupt",
            "Invalid artifact digest",
        )?,
    );
    headers.insert(
        headerName(HEADER_ARTIFACT_SESSION)?,
        headerValue(
            session,
            "artifact.ownerRequired",
            "Invalid Session identity",
        )?,
    );
    headers.insert(
        header::CONTENT_TYPE,
        headerValue(
            &reference.mediaType,
            "artifact.mediaType",
            "Invalid artifact media type",
        )?,
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        header::HeaderValue::from_static("attachment"),
    );
    Ok(response)
}
/// Bytes read from an artifact file per step.
const ARTIFACT_CHUNK: usize = 64 * 1024;
/// Streams an artifact file while hashing it. Each chunk is held until the
/// next read, so the last one leaves only after the whole content matched
/// `sha256`; otherwise the stream fails and the response ends short of its
/// declared length.
fn verifiedContent(
    file: tokio::fs::File,
    sha256: String,
    artifact: String,
) -> impl futures_util::Stream<Item = std::io::Result<axum::body::Bytes>> {
    use sha2::{Digest, Sha256};
    use tokio::io::AsyncReadExt;
    let state = (file, Sha256::new(), None::<axum::body::Bytes>, false);
    futures_util::stream::try_unfold(state, move |(mut file, mut hasher, mut held, done)| {
        let sha256 = sha256.clone();
        let artifact = artifact.clone();
        async move {
            if done {
                return Ok(None);
            }
            loop {
                let mut chunk = vec![0; ARTIFACT_CHUNK];
                let read = file.read(&mut chunk).await?;
                if read == 0 {
                    if format!("{:x}", hasher.finalize()) != sha256 {
                        eprintln!(
                            "artifact.corrupt: content of {artifact} differs from its digest"
                        );
                        return Err(std::io::Error::other("Artifact content differs"));
                    }
                    return Ok(held.map(|last| (last, (file, Sha256::new(), None, true))));
                }
                chunk.truncate(read);
                hasher.update(&chunk);
                if let Some(ready) = held.replace(chunk.into()) {
                    return Ok(Some((ready, (file, hasher, held, false))));
                }
            }
        }
    })
}
