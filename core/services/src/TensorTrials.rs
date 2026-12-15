//! Operator trials use a published binding and only the caller's session artifacts.
use crate::CapabilityRouting::CapabilityInvocation;
use crate::*;
use ArmillaryServerPorts::{Gateway::Ledger::DispatchAuthority, StableJson};

impl ServerCore {
    async fn TensorSession(&self, Caller: &Caller, Session: &str) -> Result<SessionView> {
        Caller.RequireScope(&Scope::SessionsWrite)?;
        Caller.RequireScope(&Scope::SessionsRead)?;
        self.Identity.Reach(Caller, Session).await?;
        let Owner = self.Store.Session(Session).await?;
        if Owner.State != SessionState::Active {
            return Err(Fault::New(
                "Session.NotActive",
                "An active Session is required",
            ));
        }
        Ok(Owner)
    }
    pub async fn ImportTensor(
        &self,
        Caller: &Caller,
        Session: &str,
        Data: &[u8],
    ) -> Result<ArtifactRef> {
        self.TensorSession(Caller, Session).await?;
        if Data.len() > LimitArtifactBytes as usize {
            return Err(Fault::New(
                "Attachment.Limit",
                "Tensor exceeds artifact size limit",
            ));
        }
        self.Store
            .PublishAttachment(
                Session,
                Data,
                "application/octet-stream",
                json!({"Kind":"Tensor"}),
            )
            .await
    }
    pub async fn TrialTensor(
        &self,
        Caller: &Caller,
        Session: &str,
        Request: TensorTrialRequest,
    ) -> Result<TensorTrialResult> {
        Caller.RequireScope(&Scope::ConfigurationWrite)?;
        Caller.RequireScope(&Scope::GatewayRead)?;
        let Owner = self.TensorSession(Caller, Session).await?;
        ValidateDocument("TensorTrialRequest", &json!(Request))
            .map_err(|_| Fault::New("Tensor.Input", "Invalid tensor trial"))?;
        let Target = self
            .Configuration
            .ExactCapabilityBinding(&Request.Binding)
            .await?;
        if Target.Instance.Driver != "Triton" || Target.Capability.Id != "Tensor.Infer" {
            return Err(Fault::New(
                "Tensor.Contract",
                "A Triton tensor binding is required",
            ));
        }
        // Caller-supplied IDs are scoped to the principal and session. Only the Host creates the authority.
        let Operation = StableJson::Digest(&json!([
            "TensorTrial",
            Caller.PrincipalId(),
            Session,
            Request.OperationId
        ]));
        let Authority = DispatchAuthority {
            Owner: GatewayCallOwner::Host(GatewayHostOwner {
                SessionId: Some(Session.into()),
                Kind: "Host".into(),
                OperationId: Operation.clone(),
            }),
            Fence: None,
        };
        let Context = SessionContext {
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: Session.into(),
            RunId: String::new(),
            WorkspaceId: Owner.WorkspaceId,
            WorktreeId: Owner.Worktree.map(|W| W.Id),
            Snapshot: self.Store.SessionSnapshot(Session).await?,
            Control: Arc::new(Control::default()),
        };
        let Output = self
            .Gateway
            .Capabilities
            .CallGoverned(
                CapabilityInvocation {
                    Context: Some(&Context),
                    Authority: &Authority,
                    Consumer: "Host.Capability",
                    Operation: &Operation,
                    Fingerprint: None,
                },
                &Target,
                &json!(Request.Input),
                &Context.Control.Cancel,
            )
            .await?;
        let Data: TensorOutput = serde_json::from_value(Output.Data)
            .map_err(|_| Fault::New("Tensor.Response", "Invalid tensor trial result"))?;
        Ok(TensorTrialResult {
            Outputs: Data.Outputs,
            Artifacts: Output.Artifacts,
        })
    }
}
