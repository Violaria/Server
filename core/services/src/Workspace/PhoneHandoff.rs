//! Management only. A session, model or device credential cannot issue a handoff.
use super::*;
use crate::MobileChannel::{Outcome, Send};
mod Discovery;
use ArmillaryProtocol::{
    PhoneDirectory, PhoneHandoffRequest, PhoneHandoffView, PhoneReport, PhoneResource,
};
use ArmillaryServerPorts::Principals::Resource;
use ArmillaryStore::Phones::{Change, Endpoint, Stage};

fn Missing() -> Fault {
    Fault::New("Phone.NotFound", "Phone does not exist")
}

fn Denied() -> Fault {
    Fault::New("Phone.Denied", "Phone handoff is unavailable")
}
fn Stale() -> Fault {
    Fault::New("Phone.Stale", "Inspect the phone again")
}
fn Lost() -> Fault {
    Fault::New(
        "Phone.Offline",
        "No operator confirmation from the phone node",
    )
}

fn AllPhones(Caller: &Caller) -> bool {
    match Caller {
        Caller::LocalOwner => true,
        Caller::Principal { Access, .. } => {
            matches!(Access.Grants.Phones, Some(ResourceGrant::All(_)))
        }
    }
}

impl WorkspaceService {
    pub async fn PhoneDirectory(&self, Caller: &Caller) -> Result<PhoneDirectory> {
        Caller.RequireScope(&Scope::PhonesRead)?;
        let Manage = Caller.HasScope(&Scope::PhonesManage) && AllPhones(Caller);
        let Control =
            Caller.HasScope(&Scope::PhonesControl) && Caller.HasScope(&Scope::ApprovalsWrite);
        let mut Items = self.Store.PhoneResources(Caller.Owner()).await?;
        Items.retain(|R| Caller.Allows(Resource::Phones, &R.Phone.PhoneId));
        let Candidates = if Manage {
            self.Store.PhoneCandidates(Caller.Owner()).await?
        } else {
            vec![]
        };
        let Enabled =
            self.Config.Jobs.as_ref().is_some_and(|J| {
                J.ListPhonesDescription.is_some() && !J.PhoneDescriptions.is_empty()
            });
        Ok(PhoneDirectory {
            Nodes: if Manage {
                Some(self.Store.DiscoveryNodes(Caller.Owner()).await?)
            } else {
                None
            },
            Items,
            Candidates,
            Enabled,
            Manage,
            Control,
        })
    }

    pub async fn PhoneResource(&self, Caller: &Caller, Phone: &str) -> Result<PhoneResource> {
        Caller.RequireScope(&Scope::PhonesRead)?;
        Caller.Require(Resource::Phones, Phone, Missing)?;
        self.Store
            .PhoneResources(Caller.Owner())
            .await?
            .into_iter()
            .find(|R| R.Phone.PhoneId == Phone)
            .ok_or_else(Missing)
    }

    pub async fn ChangePhone(
        &self,
        Caller: &Caller,
        Request: &str,
        Target: Option<(&str, u64)>,
        Token: Option<&str>,
    ) -> Result<PhoneResource> {
        Caller.RequireScope(&Scope::PhonesRead)?;
        Caller.RequireScope(&Scope::PhonesManage)?;
        if Token.is_some() && !AllPhones(Caller) {
            return Err(Denied());
        }
        if let Some((Id, _)) = Target {
            Caller.Require(Resource::Phones, Id, Missing)?;
        }
        let Owner = Caller.Owner();
        let Change = Change {
            Request,
            Target,
            Token,
        };
        match self.Store.BeginPhoneChange(Owner, &Change).await? {
            Stage::Done(Resource) => Ok(Resource),
            Stage::Pending {
                Phone,
                Revision,
                Next,
            } => {
                if let Some((_, OldRevision)) = Target {
                    let Old = self
                        .Store
                        .PhoneEndpoint(Owner, &Phone, true)
                        .await?
                        .ok_or_else(Lost)?;
                    self.Fence(&Old, &Phone, OldRevision, "Seal").await?;
                }
                if let Some(E) = &Next {
                    self.Fence(E, &Phone, Revision, "Bind").await?;
                }
                self.Store
                    .FinishPhoneChange(Owner, &Change, &Phone, Next.as_ref())
                    .await
            }
        }
    }

    async fn Fence(&self, E: &Endpoint, Phone: &str, Revision: u64, Action: &str) -> Result<()> {
        if E.Report.Trust.is_none() {
            return Err(Denied());
        }
        let Request = PhoneHandoffRequest {
            PhoneId: Phone.into(),
            Operation: "Inspect".into(),
            Version: None,
        };
        let View = self
            .SendOperator(&E.Device, &E.Report, &Request, Some((Action, Revision)))
            .await?;
        if View.State != "Ready" || View.Preview.is_some() {
            return Err(Stale());
        }
        Ok(())
    }

    pub async fn ControlPhone(
        &self,
        Caller: &Caller,
        Id: &str,
        Request: &PhoneHandoffRequest,
    ) -> Result<PhoneHandoffView> {
        if Id != Request.PhoneId {
            return Err(Denied());
        }
        let R = self.PhoneResource(Caller, Id).await?;
        self.Operator(Caller, &R.Device, Request).await
    }

    async fn Operator(
        &self,
        Caller: &Caller,
        Device: &str,
        Request: &PhoneHandoffRequest,
    ) -> Result<PhoneHandoffView> {
        Caller.RequireScope(&Scope::PhonesRead)?;
        Caller.RequireScope(&Scope::PhonesControl)?;
        Caller.RequireScope(&Scope::ApprovalsWrite)?;
        Caller.Require(Resource::Phones, &Request.PhoneId, Missing)?;
        ValidateDocument("PhoneHandoffRequest", &json!(Request)).map_err(|_| Denied())?;
        let Report = self
            .Store
            .OperatorPhone(Caller.Owner(), Device, &Request.PhoneId)
            .await?
            .ok_or_else(Denied)?;
        // A local-only installation can reconcile a receipt without ever
        // opening a remote operator channel or returning a business preview.
        if Report.RemoteHandoff != Some(true) {
            if Request.Operation != "Inspect"
                || self
                    .Store
                    .UnresolvedPhoneCall(Caller.Owner(), &Request.PhoneId, Device)
                    .await?
                    .is_none()
            {
                return Err(Denied());
            }
            self.ReconcilePhone(Caller.Owner(), Device, &Request.PhoneId)
                .await?;
            let Pending = self
                .Store
                .UnresolvedPhoneCall(Caller.Owner(), &Request.PhoneId, Device)
                .await?
                .is_some();
            return Ok(PhoneHandoffView {
                PhoneId: Request.PhoneId.clone(),
                State: if Pending { "Review" } else { "Local" }.into(),
                Version: ArmillaryServerPorts::StableJson::Digest(&(
                    "Local",
                    &Request.PhoneId,
                    Pending,
                )),
                Preview: None,
                ScreenUrl: None,
            });
        }
        if Request.Operation == "Inspect" {
            self.ReconcilePhone(Caller.Owner(), Device, &Request.PhoneId)
                .await?;
        } else {
            self.Store
                .RecordControl(
                    Caller.Owner(),
                    &Request.PhoneId,
                    &Report.Registration,
                    "Review",
                )
                .await?;
        }
        let View = self.SendOperator(Device, &Report, Request, None).await?;
        self.Store
            .RecordControl(
                Caller.Owner(),
                &Request.PhoneId,
                &Report.Registration,
                &View.State,
            )
            .await?;
        if let Some(Changes) = &self.PhoneChanges {
            Changes.Confirmed(Caller.Owner(), &Request.PhoneId, &View.State);
        }
        Ok(View)
    }

    /// Never send the original operation again. An unsuccessful lookup keeps the
    /// persistent interlock in place, independent of any subsequent heartbeat.
    async fn ReconcilePhone(&self, Owner: &str, Device: &str, Phone: &str) -> Result<()> {
        let Some((Id, Revision)) = self.Store.UnresolvedPhoneCall(Owner, Phone, Device).await?
        else {
            return Ok(());
        };
        let Query = Mobile::Request::Recall(Id.clone());
        let Outcome::Reply(Reply) = Send(&self.Store, &self.Shutdown, Device, Query).await else {
            return Ok(());
        };
        let State = if let Some(Error) = Reply.Fault {
            if Error.Unknown == Some(true)
                || !matches!(
                    Error.Code.as_str(),
                    "Workspace.Offline"
                        | "Phone.NotApplied"
                        | "Phone.Stale"
                        | "Phone.Busy"
                        | "Phone.Denied"
                        | "Phone.Protected"
                )
            {
                return Ok(());
            }
            "None"
        } else if Reply.Result.is_some_and(|R| {
            R.CallId == Id
                && R.Name == "Phone"
                && !R.IsError
                && crate::Jobs::Phones::VerifiedWrite(&R.Content)
        }) {
            "Confirmed"
        } else {
            return Ok(());
        };
        self.Store
            .PhoneEffect(Owner, Phone, Revision as u64, &Id, State)
            .await
    }

    async fn SendOperator(
        &self,
        Device: &str,
        Report: &PhoneReport,
        Request: &PhoneHandoffRequest,
        Fence: Option<(&str, u64)>,
    ) -> Result<PhoneHandoffView> {
        let mut Arguments = json!({
            "Registration":Report.Registration,
            "ConnectionId":Report.ConnectionId.as_ref().ok_or_else(Lost)?,
            "Request":Request,
            "DeadlineMs":chrono::Utc::now().timestamp_millis()+15_000,
        });
        if let Some((Action, Revision)) = Fence {
            Arguments["Fence"] = json!(Action);
            Arguments["BindingRevision"] = json!(Revision);
        }
        ValidateDocument("PhoneHandoffDispatch", &Arguments).map_err(|_| Denied())?;
        let Id = Id();
        let Call = Mobile::Request::Call(ToolCall {
            Id: Id.clone(),
            Name: "PhoneHandoff".into(),
            Arguments,
        });
        // Phone calls are never requeued on another stream. Lost replies
        // require a new inspection, even when the operation was a return.
        let Outcome::Reply(Reply) = Send(&self.Store, &self.Shutdown, Device, Call).await else {
            return Err(Lost());
        };
        if let Some(Error) = Reply.Fault {
            return Err(match Error.Code.as_str() {
                "Phone.Stale" => Stale(),
                "Phone.Busy" => Fault::New("Phone.Busy", "Wait for the pending operation"),
                "Phone.Denied" => Denied(),
                "Phone.Protected" => Fault::New("Phone.Protected", "Check the phone locally"),
                _ => Lost(),
            });
        }
        let Result = Reply
            .Result
            .filter(|R| R.CallId == Id && R.Name == "PhoneHandoff" && !R.IsError)
            .ok_or_else(Lost)?;
        ValidateDocument("PhoneHandoffView", &Result.Content).map_err(|_| Lost())?;
        let View: PhoneHandoffView = serde_json::from_value(Result.Content).map_err(|_| Lost())?;
        if View.ScreenUrl.is_some()
            || View.PhoneId != Request.PhoneId
            || !Confirmed(&Request.Operation, &View.State)
        {
            return Err(Stale());
        }
        if let Some(Preview) = &View.Preview {
            if Request.Operation != "Inspect"
                || !matches!(
                    (View.State.as_str(), Preview.Kind.as_str()),
                    ("Busy", "OpenChat" | "SendMessage") | ("Paused", "Checkout" | "Bill")
                )
            {
                return Err(Stale());
            }
        }
        Ok(View)
    }
}

fn Confirmed(Operation: &str, State: &str) -> bool {
    matches!(
        (Operation, State),
        (
            "Inspect",
            "Ready" | "Busy" | "Paused" | "Human" | "Review" | "Local"
        ) | ("Pause", "Paused" | "Review")
            | ("Takeover", "Human" | "Review")
            | ("Return", "Returned" | "Review")
    )
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn HeartbeatOrPauseDoesNotConfirmTakeover() {
        for State in ["Paused", "Local", "Busy", "Ready", "Returned"] {
            assert!(!Confirmed("Takeover", State));
        }
        assert!(!Confirmed("Return", "Human"));
        assert!(!Confirmed("Inspect", "Returned"));
        assert!(Confirmed("Takeover", "Human"));
        assert!(Confirmed("Takeover", "Review"));
    }
}
