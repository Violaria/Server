//! Versioned Model Gateway Core configuration. No transport, secret loading or live selection.
use super::*;
use ArmillaryCore::Gateway::{
    GatewayConfigurationStore, configurationIdentity, invalid, Kinds, validateConfiguration,
};

pub(super) async fn config(
    transaction: &mut Transaction<'_, Sqlite>,
    kind: &str,
    reference: &VersionRef,
) -> Result<GatewayConfiguration> {
    let body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM GatewayConfigVersions WHERE Kind=? AND Id=? AND Revision=?",
    )
    .bind(kind)
    .bind(&reference.id)
    .bind(i64::try_from(reference.revision).map_err(database)?)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    decode(&body.ok_or_else(|| {
        Fault::new(
            "gateway.configMissing",
            "Gateway configuration revision does not exist",
        )
    })?)
}

pub(super) async fn latest(
    transaction: &mut Transaction<'_, Sqlite>,
    kind: &str,
    id: &str,
) -> Result<GatewayConfiguration> {
    let body: Option<String> = sqlx::query_scalar("SELECT v.Body FROM GatewayConfigHeads h JOIN GatewayConfigVersions v USING(Kind,Id,Revision) WHERE h.Kind=? AND h.Id=?")
        .bind(kind).bind(id).fetch_optional(&mut **transaction).await.map_err(database)?;
    decode(&body.ok_or_else(|| {
        Fault::new(
            "gateway.configMissing",
            "Gateway configuration does not exist",
        )
    })?)
}

pub(super) async fn existing(
    transaction: &mut Transaction<'_, Sqlite>,
    kind: &str,
    reference: &VersionRef,
) -> Result<Value> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind=? AND Id=? AND Revision=?")
            .bind(kind)
            .bind(&reference.id)
            .bind(i64::try_from(reference.revision).map_err(database)?)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    decode(&body.ok_or_else(|| {
        Fault::new(
            "gateway.targetMissing",
            "Referenced instance or binding does not exist",
        )
    })?)
}

async fn references(
    transaction: &mut Transaction<'_, Sqlite>,
    value: &GatewayConfiguration,
) -> Result<()> {
    match value {
        GatewayConfiguration::Routes(entry) => {
            config(transaction, Kinds::POLICIES, &entry.value.policy).await?;
            for target in &entry.value.candidates {
                let (kind, reference) = ArmillaryCore::Gateway::targetReference(&target.target);
                let binding = existing(transaction, kind, reference).await?;
                if let GatewayTargetRef::Capability(target) = &target.target
                    && binding["capability"] != json!(target.capability)
                {
                    return Err(invalid("Capability target disagrees with its binding"));
                }
            }
        }
        GatewayConfiguration::Consumers(entry) => {
            config(transaction, Kinds::ROUTES, &entry.value.route).await?;
        }
        GatewayConfiguration::InstancePolicies(entry) => {
            existing(transaction, "instances", &entry.value.instance).await?;
            if let Some(group) = &entry.value.quotaGroup {
                config(transaction, Kinds::QUOTAS, group).await?;
            }
        }
        GatewayConfiguration::Prices(entry) => {
            existing(transaction, "instances", &entry.value.instance).await?;
        }
        _ => {}
    }
    Ok(())
}

async fn reserveNames(
    transaction: &mut Transaction<'_, Sqlite>,
    value: &GatewayConfiguration,
) -> Result<()> {
    match value {
        GatewayConfiguration::Routes(entry) => {
            for name in std::iter::once(&entry.value.id).chain(entry.value.aliases.iter()) {
                let owner: Option<String> =
                    sqlx::query_scalar("SELECT RouteId FROM GatewayRouteNames WHERE Name=?")
                        .bind(name)
                        .fetch_optional(&mut **transaction)
                        .await
                        .map_err(database)?;
                if owner.as_deref().is_some_and(|id| id != entry.value.id) {
                    return Err(Fault::new(
                        "gateway.nameConflict",
                        "Route ID or alias belongs to another route",
                    ));
                }
                sqlx::query("INSERT OR IGNORE INTO GatewayRouteNames(Name,RouteId) VALUES(?,?)")
                    .bind(name)
                    .bind(&entry.value.id)
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?;
            }
        }
        GatewayConfiguration::Consumers(entry) => {
            let conflict: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM GatewayConsumers WHERE (Consumer=? AND ConfigId!=?) OR (ConfigId=? AND Consumer!=?)")
                .bind(&entry.value.consumer).bind(&entry.value.id).bind(&entry.value.id).bind(&entry.value.consumer)
                .fetch_one(&mut **transaction).await.map_err(database)?;
            if conflict != 0 {
                return Err(Fault::new(
                    "gateway.consumerConflict",
                    "Consumer identity is already bound or changed",
                ));
            }
            sqlx::query("INSERT OR IGNORE INTO GatewayConsumers(Consumer,ConfigId) VALUES(?,?)")
                .bind(&entry.value.consumer)
                .bind(&entry.value.id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        GatewayConfiguration::InstancePolicies(entry) => {
            // A policy belongs to one instance and follows it to newer revisions; an instance has one policy.
            let instance = &entry.value.instance;
            let conflict: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM GatewayInstances WHERE (InstanceId=? AND ConfigId!=?) OR (ConfigId=? AND (InstanceId!=? OR InstanceRevision>?))")
                .bind(&instance.id).bind(&entry.value.id).bind(&entry.value.id).bind(&instance.id).bind(instance.revision as i64)
                .fetch_one(&mut **transaction).await.map_err(database)?;
            if conflict != 0 {
                return Err(Fault::new(
                    "gateway.instanceConflict",
                    "Instance has another policy, or the policy names another instance or an older revision",
                ));
            }
            sqlx::query("INSERT INTO GatewayInstances(InstanceId,InstanceRevision,ConfigId) VALUES(?,?,?) ON CONFLICT(ConfigId) DO UPDATE SET InstanceRevision=excluded.InstanceRevision")
                .bind(&instance.id).bind(instance.revision as i64).bind(&entry.value.id).execute(&mut **transaction).await.map_err(database)?;
        }
        _ => {}
    }
    Ok(())
}

#[async_trait]
impl GatewayConfigurationStore for Store {
    async fn publishGatewayConfiguration(
        &self,
        request: &GatewayPublishRequest,
    ) -> Result<GatewayConfiguration> {
        ValidateDocument("GatewayPublishRequest", &json!(request)).map_err(invalid)?;
        validateConfiguration(&request.configuration)?;
        let canonical = encode(request)?;
        if canonical.len() > crate::Limits::GATEWAY_CONFIGURATION_BYTES {
            return Err(invalid(format!(
                "Gateway configuration exceeds {}",
                ArmillaryCore::Limits::byteSize(crate::Limits::GATEWAY_CONFIGURATION_BYTES)
            )));
        }
        let (kind, id, revision) = configurationIdentity(&request.configuration);
        if Some(revision) != request.expectedRevision.checked_add(1) {
            return Err(Fault::new(
                "gateway.revisionConflict",
                "Revision must follow the expected revision",
            ));
        }
        // Immediate transaction also serializes independent Store handles/processes.
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let prior =
            sqlx::query("SELECT Request,Response FROM GatewayConfigOperations WHERE OperationId=?")
                .bind(&request.operationId)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if let Some(prior) = prior {
            if prior.get::<String, _>("Request") != canonical {
                return Err(Fault::new(
                    "gateway.operationConflict",
                    "Operation ID was used for different content",
                ));
            }
            return decode(prior.get("Response"));
        }
        let current: Option<i64> =
            sqlx::query_scalar("SELECT Revision FROM GatewayConfigHeads WHERE Kind=? AND Id=?")
                .bind(kind)
                .bind(id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        // A configuration withdrawn with its instance continues its revisions.
        let continued = match current {
            Some(revision) => Some(revision),
            None => ConfigurationRemoval::retiredGatewayRevision(&mut transaction, kind, id).await?,
        };
        if headRevision(continued) != request.expectedRevision {
            return Err(Fault::new(
                "gateway.revisionConflict",
                "Gateway configuration has changed",
            ));
        }
        if current.is_some()
            && let GatewayConfiguration::Quotas(next) = &request.configuration
            && let GatewayConfiguration::Quotas(prior) =
                latest(&mut transaction, Kinds::QUOTAS, id).await?
            && prior.value.scope != next.value.scope
        {
            return Err(invalid(
                "Quota scope identity is immutable across revisions",
            ));
        }
        if current.is_some()
            && let GatewayConfiguration::Prices(next) = &request.configuration
            && let GatewayConfiguration::Prices(prior) =
                latest(&mut transaction, Kinds::PRICES, id).await?
            // A price stays with its instance and may follow it to a newer revision.
            && (prior.value.instance.id != next.value.instance.id
                || prior.value.instance.revision > next.value.instance.revision
                || prior.value.model != next.value.model
                || prior.value.metric != next.value.metric
                || prior.value.unit != next.value.unit
                || prior.value.currency != next.value.currency)
        {
            return Err(invalid("Price identity is immutable across revisions"));
        }
        references(&mut transaction, &request.configuration).await?;
        reserveNames(&mut transaction, &request.configuration).await?;
        let body = encode(&request.configuration)?;
        sqlx::query("INSERT INTO GatewayConfigVersions(Kind,Id,Revision,Body) VALUES(?,?,?,?)")
            .bind(kind)
            .bind(id)
            .bind(revision as i64)
            .bind(&body)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        sqlx::query("INSERT INTO GatewayConfigHeads(Kind,Id,Revision) VALUES(?,?,?) ON CONFLICT(Kind,Id) DO UPDATE SET Revision=excluded.Revision")
            .bind(kind).bind(id).bind(revision as i64).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query(
            "INSERT INTO GatewayConfigOperations(OperationId,Request,Response) VALUES(?,?,?)",
        )
        .bind(&request.operationId)
        .bind(canonical)
        .bind(body)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(request.configuration.clone())
    }

    async fn gatewayConfiguration(
        &self,
        kind: &str,
        reference: &VersionRef,
    ) -> Result<GatewayConfiguration> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        config(&mut transaction, kind, reference).await
    }

    async fn gatewayConfigurations(
        &self,
        request: &GatewayConfigListRequest,
    ) -> Result<GatewayConfigPage> {
        ValidateDocument("GatewayConfigListRequest", &json!(request)).map_err(invalid)?;
        let rows: Vec<String> = sqlx::query_scalar("SELECT v.Body FROM GatewayConfigHeads h JOIN GatewayConfigVersions v USING(Kind,Id,Revision) WHERE h.Kind=? AND h.Id>? ORDER BY h.Id LIMIT ?")
            .bind(&request.kind).bind(afterIdentifier(request.afterId.as_deref()))
            .bind((request.limit+1) as i64).fetch_all(&self.pool).await.map_err(database)?;
        let more = rows.len() > request.limit as usize;
        let items: Vec<GatewayConfiguration> = rows
            .iter()
            .take(request.limit as usize)
            .map(|request| decode(request))
            .collect::<Result<_>>()?;
        let nextId = if more {
            items
                .last()
                .map(|value| configurationIdentity(value).1.to_string())
        } else {
            None
        };
        Ok(GatewayConfigPage { items, nextId })
    }

    async fn gatewayRouteNamed(&self, name: &str) -> Result<GatewayRoute> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let id: Option<String> =
            sqlx::query_scalar("SELECT RouteId FROM GatewayRouteNames WHERE Name=?")
                .bind(name)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(database)?;
        let id =
            id.ok_or_else(|| Fault::new("gateway.routeUnknown", "Route name is not configured"))?;
        let GatewayConfiguration::Routes(entry) =
            latest(&mut transaction, Kinds::ROUTES, &id).await?
        else {
            return Err(database("Invalid route record"));
        };
        if name != entry.value.id && !entry.value.aliases.iter().any(|value| value == name) {
            return Err(Fault::new(
                "gateway.aliasRetired",
                "Route alias is retired and cannot be reused",
            ));
        }
        Ok(entry.value)
    }

    async fn gatewayConsumer(&self, consumer: &str) -> Result<Option<GatewayConsumerBinding>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let id: Option<String> =
            sqlx::query_scalar("SELECT ConfigId FROM GatewayConsumers WHERE Consumer=?")
                .bind(consumer)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(database)?;
        let Some(id) = id else { return Ok(None) };
        let GatewayConfiguration::Consumers(entry) =
            latest(&mut transaction, Kinds::CONSUMERS, &id).await?
        else {
            return Err(database("Invalid consumer record"));
        };
        Ok(Some(entry.value))
    }

    async fn gatewayInstancePolicy(
        &self,
        instance: &VersionRef,
    ) -> Result<Option<GatewayInstancePolicy>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let id: Option<String> = sqlx::query_scalar(
            "SELECT ConfigId FROM GatewayInstances WHERE InstanceId=? ORDER BY InstanceRevision DESC LIMIT 1",
        )
        .bind(&instance.id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(database)?;
        let Some(id) = id else { return Ok(None) };
        let GatewayConfiguration::InstancePolicies(entry) =
            latest(&mut transaction, Kinds::INSTANCE_POLICIES, &id).await?
        else {
            return Err(database("Invalid instance policy record"));
        };
        Ok(Some(entry.value))
    }
}
