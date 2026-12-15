//! A management-only request on the selected node's live connection.
use super::*;
use ArmillaryProtocol::{
    PhoneCandidate, PhoneDiscoveryDispatch, PhoneRegistered, PhoneScanResult, PhoneSelection,
};

impl WorkspaceService {
    async fn DiscoverOn(
        &self,
        Caller: &Caller,
        Device: &str,
        Selection: Option<PhoneSelection>,
    ) -> Result<serde_json::Value> {
        Caller.RequireScope(&Scope::PhonesRead)?;
        Caller.RequireScope(&Scope::PhonesManage)?;
        if !AllPhones(Caller) {
            return Err(Denied());
        }
        if !self
            .Store
            .DiscoveryNodes(Caller.Owner())
            .await?
            .iter()
            .any(|N| N.Device == Device)
        {
            return Err(Missing());
        }
        let Id = Id();
        let Arguments = json!(PhoneDiscoveryDispatch {
            Device: Device.into(),
            Selection,
            DeadlineMs: chrono::Utc::now().timestamp_millis() as u64 + 15_000,
        });
        ValidateDocument("PhoneDiscoveryDispatch", &Arguments).map_err(|_| Denied())?;
        let Call = Mobile::Request::Call(ToolCall {
            Id: Id.clone(),
            Name: "PhoneDiscovery".into(),
            Arguments,
        });
        let Outcome::Reply(Reply) = Send(&self.Store, &self.Shutdown, Device, Call).await else {
            return Err(Lost());
        };
        if let Some(Error) = Reply.Fault {
            return Err(match Error.Code.as_str() {
                "Phone.Stale" => Stale(),
                "Phone.Denied" => Denied(),
                "Phone.Duplicate" => {
                    Fault::New("Phone.Duplicate", "Name or target already registered")
                }
                _ => Lost(),
            });
        }
        Ok(Reply
            .Result
            .filter(|R| R.CallId == Id && R.Name == "PhoneDiscovery" && !R.IsError)
            .ok_or_else(Lost)?
            .Content)
    }

    pub async fn ScanPhones(&self, Caller: &Caller, Device: &str) -> Result<PhoneScanResult> {
        let Data = self.DiscoverOn(Caller, Device, None).await?;
        ValidateDocument("PhoneScanResult", &Data).map_err(|_| Lost())?;
        serde_json::from_value(Data).map_err(|_| Lost())
    }

    pub async fn RegisterPhone(
        &self,
        Caller: &Caller,
        Selection: PhoneSelection,
    ) -> Result<PhoneCandidate> {
        let Device = Selection.Device.clone();
        let Name = Selection.Name.clone();
        let Data = self.DiscoverOn(Caller, &Device, Some(Selection)).await?;
        ValidateDocument("PhoneRegistered", &Data).map_err(|_| Lost())?;
        let R: PhoneRegistered = serde_json::from_value(Data).map_err(|_| Lost())?;
        // The lease and the reply travel independently. Never guess by name.
        for _ in 0..40 {
            if let Some(C) = self
                .Store
                .MatchingCandidates(Caller.Owner(), Some((&Device, &R.Registration)))
                .await?
                .pop()
            {
                if C.Name != Name || !C.Applications.is_empty() {
                    return Err(Stale());
                }
                return Ok(C);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Err(Stale())
    }
}
