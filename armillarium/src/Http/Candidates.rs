use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SelectionCursor {
    After: Option<String>,
}
pub(crate) async fn ModelSelections(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Query(Cursor): Query<SelectionCursor>,
) -> Api<ModelSelectionPage> {
    Ok(Json(
        Service
            .Host
            .ModelCandidateSelections(&Caller, &Session, PageCursor(Cursor.After.as_deref())?)
            .await?,
    ))
}
pub(crate) async fn ModelSelection(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Attempt)): RoutePath<(String, String)>,
) -> Api<ModelSelectionDetail> {
    Ok(Json(
        Service
            .Host
            .ModelCandidateDetail(&Caller, &Session, &Attempt)
            .await?,
    ))
}
pub(crate) async fn ChooseModelCandidate(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Attempt)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<ModelSelectionSummary> {
    Ok(Json(
        Service
            .Host
            .DecideModelCandidate(
                &Caller,
                &Session,
                &Attempt,
                &Parse(Body, "ModelCandidateDecision")?,
            )
            .await?,
    ))
}
pub(crate) async fn RecoverRunCandidates(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Run)): RoutePath<(String, String)>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<RunView> {
    let Key = IdempotencyKey(&Headers)?;
    Ok(Json(
        Service
            .Host
            .RecoverRunCandidates(
                &Caller,
                &Session,
                &Run,
                Key,
                &Parse(Body, "RunCandidateRecoveryRequest")?,
            )
            .await?,
    ))
}
