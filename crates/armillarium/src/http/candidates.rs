use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SelectionCursor {
    after: Option<String>,
}
pub(crate) async fn modelSelections(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    Query(cursor): Query<SelectionCursor>,
) -> Api<ModelSelectionPage> {
    Ok(Json(
        service
            .host
            .modelCandidateSelections(&caller, &session, pageCursor(cursor.after.as_deref())?)
            .await?,
    ))
}
pub(crate) async fn modelSelection(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, attempt)): RoutePath<(String, String)>,
) -> Api<ModelSelectionDetail> {
    Ok(Json(
        service
            .host
            .modelCandidateDetail(&caller, &session, &attempt)
            .await?,
    ))
}
pub(crate) async fn chooseModelCandidate(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, attempt)): RoutePath<(String, String)>,
    body: Body,
) -> Api<ModelSelectionSummary> {
    Ok(Json(
        service
            .host
            .decideModelCandidate(
                &caller,
                &session,
                &attempt,
                &parse(body, "ModelCandidateDecision")?,
            )
            .await?,
    ))
}
pub(crate) async fn recoverRunCandidates(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, run)): RoutePath<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Api<RunView> {
    let key = idempotencyKey(&headers)?;
    Ok(Json(
        service
            .host
            .recoverRunCandidates(
                &caller,
                &session,
                &run,
                key,
                &parse(body, "RunCandidateRecoveryRequest")?,
            )
            .await?,
    ))
}
