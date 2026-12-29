use super::*;

impl ServerCore {
    pub async fn Triggers(&self) -> Result<TriggerList> {
        self.TriggerService()?;
        self.Store.Triggers().await
    }
    pub async fn Trigger(&self, Id: &str) -> Result<TriggerView> {
        self.TriggerService()?;
        self.Store.Trigger(Id).await
    }
    pub async fn TriggerHistory(&self, Id: &str, Before: Option<u64>) -> Result<TriggerHistory> {
        self.TriggerService()?;
        self.Store.TriggerHistory(Id, Before).await
    }
    pub async fn TriggerFire(&self, Id: &str, Fire: &str) -> Result<TriggerFireView> {
        self.TriggerService()?;
        self.Store.TriggerFire(Id, Fire).await
    }
    pub async fn PreviewTrigger(&self, Request: &TriggerPreviewRequest) -> Result<TriggerPreview> {
        self.TriggerService()?;
        ValidateDocument("TriggerPreviewRequest", &json!(Request))
            .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
        Validation::Definition(
            &self.Tooling.Capabilities.Schemas,
            &Request.Definition,
            Request.AfterUnixMs,
        )?;
        let mut After = Request.AfterUnixMs;
        let mut Occurrences = vec![];
        for _ in 0..5 {
            let Some((Nominal, Due)) = Validation::Next(&Request.Definition, After)? else {
                break;
            };
            if Request.Definition.ExpiresAtUnixMs != 0 && Due >= Request.Definition.ExpiresAtUnixMs
            {
                break;
            }
            Occurrences.push(TriggerOccurrence {
                NominalUnixMs: Nominal,
                DueUnixMs: Due,
            });
            After = Due;
            if matches!(&Request.Definition.Schedule,TriggerSchedule::Cron(Schedule) if !Schedule.Recurring)
            {
                break;
            }
        }
        Ok(TriggerPreview {
            Occurrences,
            TimezoneDatabaseVersion: Calendar::TzdbVersion.into(),
        })
    }
    /// Publishes a trigger whose Recipe and workspace the caller holds grants
    /// for; its Sessions belong to the caller.
    pub async fn PublishTrigger(
        &self,
        Caller: &Caller,
        Request: &TriggerPublishRequest,
    ) -> Result<TriggerView> {
        self.AuthorizeTrigger(Caller, &Request.Definition).await?;
        let Publisher = match Caller {
            Caller::LocalOwner => TriggerPublisher::LocalOwner,
            Caller::Principal {
                Id,
                KeyId: Some(Key),
                ..
            } => TriggerPublisher::Key {
                PrincipalId: Id.clone(),
                KeyId: Key.clone(),
            },
            Caller::Principal { .. } => {
                return Err(Fault::New(
                    "Auth.KeyInvalid",
                    "Trigger publication requires an authenticated key",
                ));
            }
        };
        let Manager = self.TriggerService()?;
        let _Gate = Manager.Gate.lock().await;
        self.TriggerService()?;
        ValidateDocument("TriggerPublishRequest", &json!(Request))
            .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
        Validation::Definition(
            &self.Tooling.Capabilities.Schemas,
            &Request.Definition,
            NowMs()?,
        )?;
        let (_, Hash) = self
            .Configuration
            .TriggerSnapshotFor(&Request.Definition, "triggerDependency", Caller.Owner())
            .await?;
        self.Store
            .PublishTrigger(Request, &Hash, Calendar::TzdbVersion, &Publisher)
            .await
    }
    pub(super) async fn AuthorizeTrigger(
        &self,
        Caller: &Caller,
        Definition: &TriggerDefinition,
    ) -> Result<()> {
        use ArmillaryServerPorts::Principals::Resource;
        if !Caller.HasScope(&Scope::TriggersWrite) || !Caller.HasScope(&Scope::SessionsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Trigger execution requires trigger and Session write scopes",
            ));
        }
        if matches!(Definition.Schedule, TriggerSchedule::Cron(_))
            && let Some(Config) = &self.Config.SessionCron
        {
            Config.RequireTimer(&Definition.Recipe.Id)?;
        }
        let (RecipeId, _) = self.Store.RecipeNames(&Definition.Recipe.Id).await?;
        Caller.Require(Resource::Recipes, RecipeId, || {
            Fault::New("Recipe.NotFound", "Agent Recipe does not exist")
        })?;
        Caller.Require(Resource::Workspaces, &Definition.WorkspaceId, || {
            Fault::New("Workspace.NotFound", "Workspace does not exist")
        })?;
        Ok(())
    }
    pub async fn SetTriggerState(
        &self,
        Caller: &Caller,
        Id: &str,
        Request: &TriggerStateRequest,
    ) -> Result<TriggerView> {
        ValidateDocument("TriggerStateRequest", &json!(Request))
            .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
        Caller.RequireScope(&Scope::TriggersWrite)?;
        let Manager = self.TriggerService()?;
        let _Gate = Manager.Gate.lock().await;
        self.TriggerService()?;
        self.Store.RequireTriggerOwner(Id, Caller).await?;
        let Current = self.Store.Trigger(Id).await?;
        if Current.Version == Request.ExpectedVersion + 1 && Current.State == Request.State {
            return Ok(Current);
        }
        let Next = if Request.State == "Enabled" {
            if matches!(Current.Definition.Schedule, TriggerSchedule::Cron(_))
                && let Some(Config) = &self.Config.SessionCron
            {
                Config.RequireTimer(&Current.Definition.Recipe.Id)?;
            }
            if Current.TimezoneDatabaseVersion != Calendar::TzdbVersion {
                return Err(Fault::New(
                    "Trigger.TimezoneChanged",
                    "Timezone database changed; publish a reviewed revision",
                ));
            }
            Validation::NotExpired(&Current.Definition, NowMs()?)?;
            let (_, Hash) = self
                .Configuration
                .TriggerSnapshot(&Current.Definition, "triggerDependency")
                .await?;
            if Hash != Current.DependencyDigest {
                return Err(Fault::New(
                    "Trigger.DependencyChanged",
                    "Published dependencies changed; publish a reviewed revision",
                ));
            }
            if Current.NextNominalUnixMs.is_none() {
                if matches!(&Current.Definition.Schedule,TriggerSchedule::Cron(Schedule) if !Schedule.Recurring)
                    && self
                        .Store
                        .TriggerHistory(Id, None)
                        .await?
                        .Items
                        .iter()
                        .any(|Fire| Fire.Revision == Current.Definition.Revision)
                {
                    return Err(Fault::New(
                        "Trigger.Exhausted",
                        "One-shot occurrence already exists; publish a new revision",
                    ));
                }
                Validation::Next(&Current.Definition, NowMs()?)?
            } else {
                None
            }
        } else {
            None
        };
        self.Store.SetTriggerState(Id, Request, Next).await
    }
    pub async fn DeliverTriggerEvent(
        &self,
        Caller: &Caller,
        Id: &str,
        Request: &TriggerEventRequest,
    ) -> Result<TriggerFireView> {
        Caller.RequireScope(&Scope::TriggersWrite)?;
        let Manager = self.TriggerService()?;
        let _Gate = Manager.Gate.lock().await;
        self.TriggerService()?;
        self.Store.RequireTriggerOwner(Id, Caller).await?;
        ValidateDocument("TriggerEventRequest", &json!(Request))
            .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
        let Hash = Digest(&ArmillaryServerPorts::StableJson::ToVec(Request).expect("JSON"));
        let Key = format!("event:{}", Request.IdempotencyKey);
        if let Some(Receipt) = self.Store.TriggerRetry(Id, &Key, &Hash).await? {
            return self.Store.TriggerFire(Id, &Receipt.Id).await;
        }
        let Trigger = self.Store.Trigger(Id).await?;
        Validation::Payload(
            &self.Tooling.Capabilities.Schemas,
            &Trigger.Definition,
            Request,
        )?;
        let Now = NowMs()?;
        self.Store.AdmitTrigger(TriggerAdmission {Trigger:&Trigger,OccurrenceKey:&Key,RequestHash:&Hash,Payload:&Request.Payload,NominalMs:Now,NowMs:Now,State:"Pending",Next:None,MaxActive:Manager.Config.MaxActive}).await?
            .ok_or_else(||Fault::New("Trigger.Busy","Previous owned work or service capacity blocks this delivery; retry the same key"))
    }
    pub async fn DecideTriggerFire(
        &self,
        Caller: &Caller,
        Id: &str,
        Fire: &str,
        Request: &TriggerFireDecision,
    ) -> Result<TriggerFireView> {
        Caller.RequireScope(&Scope::ApprovalsWrite)?;
        let Manager = self.TriggerService()?;
        let _Gate = Manager.Gate.lock().await;
        self.TriggerService()?;
        self.Store.RequireTriggerOwner(Id, Caller).await?;
        ValidateDocument("TriggerFireDecision", &json!(Request))
            .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
        if Request.Decision == "Run" && self.Store.TriggerFire(Id, Fire).await?.State == "Missed" {
            // Expired definitions never gain new execution authority through review.
            let Original = self.Store.TriggerFireDefinition(Id, Fire).await?;
            Validation::NotExpired(&Original, NowMs()?)?;
        }
        self.Store
            .DecideTriggerFire(Id, Fire, &Request.Decision, Manager.Config.MaxActive)
            .await
    }
}
