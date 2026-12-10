use super::*;

impl Host {
    pub async fn triggers(&self) -> Result<TriggerList> {
        self.triggerService()?;
        self.store.triggers().await
    }
    pub async fn trigger(&self, id: &str) -> Result<TriggerView> {
        self.triggerService()?;
        self.store.trigger(id).await
    }
    pub async fn triggerHistory(&self, id: &str, before: Option<u64>) -> Result<TriggerHistory> {
        self.triggerService()?;
        self.store.triggerHistory(id, before).await
    }
    pub async fn triggerFire(&self, id: &str, fire: &str) -> Result<TriggerFireView> {
        self.triggerService()?;
        self.store.triggerFire(id, fire).await
    }
    pub async fn previewTrigger(&self, request: &TriggerPreviewRequest) -> Result<TriggerPreview> {
        self.triggerService()?;
        validate("TriggerPreviewRequest", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        validation::definition(&self.schemas, &request.definition, request.afterUnixMs)?;
        let mut after = request.afterUnixMs;
        let mut occurrences = vec![];
        for _ in 0..5 {
            let Some((nominal, due)) = validation::next(&request.definition, after)? else {
                break;
            };
            if request.definition.expiresAtUnixMs != 0 && due >= request.definition.expiresAtUnixMs
            {
                break;
            }
            occurrences.push(TriggerOccurrence {
                nominalUnixMs: nominal,
                dueUnixMs: due,
            });
            after = due;
            if matches!(&request.definition.schedule,TriggerSchedule::Cron(schedule) if !schedule.recurring)
            {
                break;
            }
        }
        Ok(TriggerPreview {
            occurrences,
            timezoneDatabaseVersion: calendar::TZDB_VERSION.into(),
        })
    }
    /// Publishes a trigger whose Recipe and workspace the caller holds grants
    /// for; its Sessions belong to the caller.
    pub async fn publishTrigger(
        &self,
        caller: &Caller,
        request: &TriggerPublishRequest,
    ) -> Result<TriggerView> {
        use armillaryCore::principals::Resource;
        let definition = &request.definition;
        let (recipeId, _) = self.store.recipeNames(&definition.recipe.id).await?;
        caller.require(Resource::Recipes, recipeId, || {
            Fault::new("recipe.notFound", "Agent Recipe does not exist")
        })?;
        caller.require(Resource::Workspaces, &definition.workspaceId, || {
            Fault::new("workspace.notFound", "Workspace does not exist")
        })?;
        let manager = self.triggerService()?;
        let _gate = manager.gate.lock().await;
        self.triggerService()?;
        validate("TriggerPublishRequest", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        validation::definition(&self.schemas, &request.definition, nowMs()?)?;
        let (_, hash) = self
            .triggerSnapshot(&request.definition, "triggerDependency")
            .await?;
        self.store
            .publishTrigger(request, &hash, calendar::TZDB_VERSION, caller.principalId())
            .await
    }
    pub async fn setTriggerState(
        &self,
        id: &str,
        request: &TriggerStateRequest,
    ) -> Result<TriggerView> {
        validate("TriggerStateRequest", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        let manager = self.triggerService()?;
        let _gate = manager.gate.lock().await;
        self.triggerService()?;
        let current = self.store.trigger(id).await?;
        if current.version == request.expectedVersion + 1 && current.state == request.state {
            return Ok(current);
        }
        let next = if request.state == "enabled" {
            if current.timezoneDatabaseVersion != calendar::TZDB_VERSION {
                return Err(Fault::new(
                    "trigger.timezoneChanged",
                    "Timezone database changed; publish a reviewed revision",
                ));
            }
            validation::notExpired(&current.definition, nowMs()?)?;
            let (_, hash) = self
                .triggerSnapshot(&current.definition, "triggerDependency")
                .await?;
            if hash != current.dependencyDigest {
                return Err(Fault::new(
                    "trigger.dependencyChanged",
                    "Published dependencies changed; publish a reviewed revision",
                ));
            }
            if current.nextNominalUnixMs.is_none() {
                if matches!(&current.definition.schedule,TriggerSchedule::Cron(schedule) if !schedule.recurring)
                    && self
                        .store
                        .triggerHistory(id, None)
                        .await?
                        .items
                        .iter()
                        .any(|fire| fire.revision == current.definition.revision)
                {
                    return Err(Fault::new(
                        "trigger.exhausted",
                        "One-shot occurrence already exists; publish a new revision",
                    ));
                }
                validation::next(&current.definition, nowMs()?)?
            } else {
                None
            }
        } else {
            None
        };
        self.store.setTriggerState(id, request, next).await
    }
    pub async fn deliverTriggerEvent(
        &self,
        id: &str,
        request: &TriggerEventRequest,
    ) -> Result<TriggerFireView> {
        let manager = self.triggerService()?;
        let _gate = manager.gate.lock().await;
        self.triggerService()?;
        validate("TriggerEventRequest", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        let hash = digest(&armillaryCore::stableJson::toVec(request).expect("JSON"));
        let key = format!("event:{}", request.idempotencyKey);
        if let Some(receipt) = self.store.triggerRetry(id, &key, &hash).await? {
            return self.store.triggerFire(id, &receipt.id).await;
        }
        let trigger = self.store.trigger(id).await?;
        validation::payload(&self.schemas, &trigger.definition, request)?;
        let now = nowMs()?;
        self.store.admitTrigger(TriggerAdmission {trigger:&trigger,occurrenceKey:&key,requestHash:&hash,payload:&request.payload,nominalMs:now,nowMs:now,state:"pending",next:None,maxActive:manager.config.maxActive}).await?
            .ok_or_else(||Fault::new("trigger.busy","Previous owned work or service capacity blocks this delivery; retry the same key"))
    }
    pub async fn decideTriggerFire(
        &self,
        id: &str,
        fire: &str,
        request: &TriggerFireDecision,
    ) -> Result<TriggerFireView> {
        let manager = self.triggerService()?;
        let _gate = manager.gate.lock().await;
        self.triggerService()?;
        validate("TriggerFireDecision", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        if request.decision == "run" && self.store.triggerFire(id, fire).await?.state == "missed" {
            // Expired definitions never gain new execution authority through review.
            let original = self.store.triggerFireDefinition(id, fire).await?;
            validation::notExpired(&original, nowMs()?)?;
        }
        self.store
            .decideTriggerFire(id, fire, &request.decision, manager.config.maxActive)
            .await
    }
}
