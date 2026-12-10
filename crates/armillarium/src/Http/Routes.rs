//! The route table. `HttpRoutes` decides which paths and methods exist; this
//! module decides only which handler serves each operation, and a router
//! exists only when the two name exactly the same operations.
use super::*;
use axum::handler::Handler;
use axum::routing::{MethodFilter, MethodRouter, on};

/// Serves one operation under the method its route declares.
type Bind = Box<dyn Fn(MethodFilter) -> MethodRouter<Arc<Service>>>;
pub(crate) struct Operation {
    name: String,
    bind: Bind,
}
/// The entry of `MemoryOperations` or `GatewayOperations` a route serves,
/// attached to the request by that route.
#[derive(Clone)]
pub(crate) struct FamilyOperation(pub(crate) &'static str);

fn routeFault(message: String) -> Fault {
    Fault::new("server.routes", message)
}
fn operation<H, T>(name: &str, handler: H) -> Operation
where
    H: Handler<T, Arc<Service>>,
    T: 'static,
{
    Operation {
        name: name.into(),
        bind: Box::new(move |filter| on(filter, handler.clone())),
    }
}
fn operationWithLimit<H, T>(name: &str, handler: H, bytes: u64) -> Operation
where
    H: Handler<T, Arc<Service>>,
    T: 'static,
{
    Operation {
        name: name.into(),
        bind: Box::new(move |filter| {
            on(filter, handler.clone())
                .layer::<_, Infallible>(DefaultBodyLimit::max(bytes as usize))
        }),
    }
}

/// One operation per entry of `family`, under the name the entry declares.
fn familyOperations<H, T>(
    family: &'static [(&'static str, &'static str, &'static str, &'static str)],
    handler: H,
    bodyLimit: u64,
) -> Vec<Operation>
where
    H: Handler<T, Arc<Service>>,
    T: 'static,
{
    family
        .iter()
        .map(|(path, _, _, name)| {
            let handler = handler.clone();
            Operation {
                name: (*name).into(),
                bind: Box::new(move |filter| {
                    let limit = DefaultBodyLimit::max(bodyLimit as usize);
                    on(filter, handler.clone())
                        .layer::<_, Infallible>(Extension(FamilyOperation(path)))
                        .layer::<_, Infallible>(limit)
                }),
            }
        })
        .collect()
}
/// Every handler of the service under the name of the operation it serves.
pub(crate) fn operations() -> Vec<Operation> {
    let mut operations = vec![
        operation("discover", discover),
        operation("health", health),
        operation("listWorkspaces", listWorkspaces),
        operation("toolDefinitions", toolDefinitions),
        operation("listDrivers", listDrivers),
        operation("listWorkflowNodes", listWorkflowNodes),
        operation("checkWorkflow", checkWorkflow),
        operation("currentIdentity", currentIdentity),
        operation("browserLogin", browserLogin),
        operation("browserLogout", browserLogout),
        operation("passwordLogin", passwordLogin),
        operation("listSessions", listSessions),
        operation("createSession", createSession),
        operation("sessionSnapshot", sessionSnapshot),
        operation("sessionHistory", sessionHistory),
        operation("createSessionBranch", createSessionBranch),
        operation("observeWorkspaceLanguage", observeWorkspaceLanguage),
        operation("sessionCapabilities", sessionCapabilities),
        operation("sessionSettings", sessionSettings),
        operation("publishSessionSettings", publishSessionSettings),
        operation("setApprovalMode", setApprovalMode),
        operation("sessionEvents", sessionEvents),
        operation("pauseSession", pauseSession),
        operation("resumeSession", resumeSession),
        operation("closeSession", closeSession),
        operation("archiveSession", archiveSession),
        operation("restoreSession", restoreSession),
        operation("labelSession", labelSession),
        operation("moveSession", moveSession),
        operation("deleteSession", deleteSession),
        operation("createRun", createRun),
        operation("getRun", getRun),
        operation("previewWorkflowSubmission", previewWorkflowSubmission),
        operation("getRunEffect", getRunEffect),
        operation("cancelRun", cancelRun),
        operation("runSnapshot", runSnapshot),
        operation("reconcileRun", reconcileRun),
        operation("resolveRun", resolveRun),
        operation("decideApproval", decideApproval),
        operation("listConfig", listConfig),
        operation("publishConfig", publishConfig),
        operation("getConfig", getConfig),
        operation("deleteConfig", deleteConfig),
        operation("renameRecipe", renameRecipe),
        operation("probeInstance", probeInstance),
        operation("getArtifact", getArtifact),
        operation("listSessionMedia", listSessionMedia),
        operationWithLimit(
            "importSessionAttachment",
            importSessionAttachment,
            LimitMediaAttachmentBytes,
        ),
        operation("listComputers", listComputers),
        operation("connectComputer", connectComputer),
        operation("deleteComputer", deleteComputer),
        operation("openFolder", openFolder),
        operation("computerCalls", computerCalls),
        operationWithLimit("replyComputerCall", replyComputerCall, REPLY_BYTES),
        operation("listWorktrees", listWorktrees),
        operation("removeWorktree", removeWorktree),
        operation("listJobs", listJobs),
        operation("prepareExecution", prepareExecution),
        operation("acceptExecution", acceptExecution),
        operation("getExecution", getExecution),
        operation("renewExecution", renewExecution),
        operation("cancelExecution", cancelExecution),
        operation("getJob", getJob),
        operation("enqueueJobNotice", enqueueJobNotice),
        operation("jobOutput", jobOutput),
        operation("observeJob", observeJob),
        operation("interactJob", interactJob),
        operation("cancelJob", cancelJob),
        operation("reconcileJob", reconcileJob),
        operation("resumeWorkflow", resumeWorkflow),
        operation("workflowActivities", workflowActivities),
        operation("reconcileWorkflowActivity", reconcileWorkflowActivity),
        operation("signalWorkflow", signalWorkflow),
        operation("listTriggers", listTriggers),
        operation("publishTrigger", publishTrigger),
        operation("previewTrigger", previewTrigger),
        operation("getTrigger", getTrigger),
        operation("setTriggerState", setTriggerState),
        operation("deliverTriggerEvent", deliverTriggerEvent),
        operation("triggerHistory", triggerHistory),
        operation("triggerFire", triggerFire),
        operation("decideTriggerFire", decideTriggerFire),
        operation("stageSettings", stageSettings),
        operation("publishStageSettings", publishStageSettings),
        operation("compactionSettings", compactionSettings),
        operation("publishCompactionSettings", publishCompactionSettings),
        operation("listSessionInputs", listSessionInputs),
        operation("enqueueSessionInput", enqueueSessionInput),
        operation("getSessionInput", getSessionInput),
        operation("withdrawSessionInput", withdrawSessionInput),
        operation("listSessionCrons", listSessionCrons),
        operation("createSessionCron", createSessionCron),
        operation("getSessionCron", getSessionCron),
        operation("deleteSessionCron", deleteSessionCron),
        operation("decideSessionCron", decideSessionCron),
        operation("sessionCronHistory", sessionCronHistory),
        operation("listAgents", listAgents),
        operation("startAgent", startAgent),
        operation("acceptedAgent", acceptedAgent),
        operation("getAgent", getAgent),
        operation("agentExecutions", agentExecutions),
        operation("continueAgent", continueAgent),
        operation("agentInbox", agentInbox),
        operation("sendAgentMessage", sendAgentMessage),
        operation("acceptedAgentMessage", acceptedAgentMessage),
        operation("stopAgent", stopAgent),
        operation("getAgentExecution", getAgentExecution),
        operation("recoverAgent", recoverAgent),
        operation("agentActivities", agentActivities),
        operation("agentTranscript", agentTranscript),
        operation("reconcileAgent", reconcileAgent),
        operation("getAgentApproval", getAgentApproval),
        operation("decideAgentApproval", decideAgentApproval),
        operation("listMcpConnections", listMcpConnections),
        operation("probeMcpConnection", probeMcpConnection),
        operation("listHooks", listHooks),
        operation("listPermissionRules", listPermissionRules),
        operation("createPermissionRule", createPermissionRule),
        operation("deletePermissionRule", deletePermissionRule),
        operation("researchCapabilities", researchCapabilities),
        operation("collectResearchPage", collectResearchPage),
        operation("modelSelections", modelSelections),
        operation("modelSelection", modelSelection),
        operation("chooseModelCandidate", chooseModelCandidate),
        operation("recoverRunCandidates", recoverRunCandidates),
        operation("listAttention", listAttention),
        operation("attentionEvents", attentionEvents),
        operation("markSessionSeen", markSessionSeen),
        operation("listModels", listModels),
        operation("getModel", getModel),
        operation("createModelCall", createModelCall),
        operation("previewModelCall", previewModelCall),
        operation("listModelCalls", listModelCalls),
        operation("getModelCall", getModelCall),
        operation("modelCallEvents", modelCallEvents),
        operation("cancelModelCall", cancelModelCall),
        operation("listRecipes", listRecipes),
        operation("getRecipe", getRecipe),
        operation("createRecipeRun", createRecipeRun),
        operation("listPrincipals", listPrincipals),
        operation("createPrincipal", createPrincipal),
        operation("getPrincipal", getPrincipal),
        operation("setPrincipalAccess", setPrincipalAccess),
        operation("disablePrincipal", disablePrincipal),
        operation("enablePrincipal", enablePrincipal),
        operation("listKeys", listKeys),
        operation("createKey", createKey),
        operation("getKey", getKey),
        operation("revokeKey", revokeKey),
    ];
    operations.extend(familyOperations(
        MemoryOperations,
        memoryOperation,
        LimitMemoryRequestBytes,
    ));
    operations.extend(familyOperations(
        GatewayOperations,
        gatewayOperation,
        LimitRequestBytes,
    ));
    operations
}
/// The router of `routes`, each served by the operation of its name. Fails
/// when a route has no operation or an operation has no route.
pub(crate) fn apiRouter(
    routes: &[Route],
    operations: Vec<Operation>,
) -> Result<Router<Arc<Service>>> {
    let mut binds = BTreeMap::new();
    for operation in operations {
        if binds.contains_key(&operation.name) {
            return Err(routeFault(format!(
                "Operation {} has two handlers",
                operation.name
            )));
        }
        binds.insert(operation.name, operation.bind);
    }
    let mut unrouted: std::collections::BTreeSet<&str> = binds.keys().map(String::as_str).collect();
    let mut router = Router::new();
    for route in routes {
        let bind = binds
            .get(route.operation)
            .ok_or_else(|| routeFault(format!("Route {} has no handler", route.operation)))?;
        let method = Method::from_bytes(route.method.to_ascii_uppercase().as_bytes())
            .map_err(|error| routeFault(format!("Route {}: {error}", route.operation)))?;
        let filter = MethodFilter::try_from(method)
            .map_err(|error| routeFault(format!("Route {}: {error}", route.operation)))?;
        let mut served = bind(filter);
        if let Some(scope) = route.scope {
            let scope: Scope = serde_json::from_value(json!(scope))
                .map_err(|error| routeFault(format!("Route {}: {error}", route.operation)))?;
            if scope == Scope::ExecutionsRun {
                served = served.layer::<_, Infallible>(DefaultBodyLimit::max(
                    LimitExecutionRequestBytes as usize,
                ));
            }
            served = served.layer(middleware::from_fn(move |request, next| {
                requireScope(scope.clone(), request, next)
            }));
        }
        router = router.route(route.path, served);
        unrouted.remove(route.operation);
    }
    if let Some(name) = unrouted.first() {
        return Err(routeFault(format!("Handler {name} has no route")));
    }
    Ok(router.layer(DefaultBodyLimit::max(LimitRequestBytes as usize)))
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn refusal(result: Result<Router<Arc<Service>>>) -> Fault {
        match result {
            Ok(_) => Fault::new("fixture.accepted", "Router was built"),
            Err(fault) => fault,
        }
    }
    #[test]
    fn everyProtocolRouteHasExactlyOneHandler() {
        assert!(apiRouter(HttpRoutes, operations()).is_ok());
        assert_eq!(operations().len(), HttpRoutes.len());
    }
    #[test]
    fn routeWithoutHandlerFailsConstruction() {
        let mut table = operations();
        table.retain(|operation| operation.name != "getRun");
        let fault = refusal(apiRouter(HttpRoutes, table));
        assert_eq!(fault.code, "server.routes");
        assert_eq!(fault.message, "Route getRun has no handler");
    }
    #[test]
    fn handlerWithoutRouteFailsConstruction() {
        let mut table = operations();
        table.push(operation("absentOperation", notFound));
        let fault = refusal(apiRouter(HttpRoutes, table));
        assert_eq!(fault.code, "server.routes");
        assert_eq!(fault.message, "Handler absentOperation has no route");
        // The same holds when the registry stops naming a served operation.
        let fault = refusal(apiRouter(&HttpRoutes[1..], operations()));
        assert_eq!(
            fault.message,
            format!("Handler {} has no route", HttpRoutes[0].operation)
        );
    }
    #[test]
    fn handlerRegisteredTwiceFailsConstruction() {
        let mut table = operations();
        table.push(operation("getRun", notFound));
        let fault = refusal(apiRouter(HttpRoutes, table));
        assert_eq!(fault.message, "Operation getRun has two handlers");
    }
    #[test]
    fn familyOperationsNameEveryRegistryEntryOnce() {
        for (family, limit) in [
            (MemoryOperations, LimitMemoryRequestBytes),
            (GatewayOperations, LimitRequestBytes),
        ] {
            let served = familyOperations(family, notFound, limit);
            assert_eq!(served.len(), family.len());
            for (operation, (path, _, _, name)) in served.iter().zip(family) {
                let route = HttpRoutes
                    .iter()
                    .find(|route| route.operation == operation.name)
                    .unwrap();
                assert_eq!(operation.name, *name);
                assert!(route.path.starts_with(ApiPrefix) && route.path.ends_with(path));
            }
        }
    }
}
