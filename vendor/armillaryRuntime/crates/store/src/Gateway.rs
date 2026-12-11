//! Versioned Model Gateway Core configuration. No transport, secret loading or live selection.
use super::*;
use ArmillaryCore::Gateway::{
    ConfigurationIdentity, GatewayConfigurationStore, Invalid, Kinds, ValidateConfiguration,
};

pub(super) async fn Config(
    Transaction: &mut Transaction<'_, Sqlite>,
    Kind: &str,
    Reference: &VersionRef,
) -> Result<GatewayConfiguration> {
    // A reference by ID names the newest revision.
    if !Reference.Resolved() {
        return Latest(Transaction, Kind, &Reference.Id).await;
    }
    let Body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM GatewayConfigVersions WHERE Kind=? AND Id=? AND Revision=?",
    )
    .bind(Kind)
    .bind(&Reference.Id)
    .bind(i64::try_from(Reference.Revision).map_err(Database)?)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    Decode(&Body.ok_or_else(|| {
        Fault::New(
            "Gateway.ConfigMissing",
            "Gateway configuration revision does not exist",
        )
    })?)
}

pub(super) async fn Latest(
    Transaction: &mut Transaction<'_, Sqlite>,
    Kind: &str,
    Id: &str,
) -> Result<GatewayConfiguration> {
    let Body: Option<String> = sqlx::query_scalar("SELECT v.Body FROM GatewayConfigHeads h JOIN GatewayConfigVersions v USING(Kind,Id,Revision) WHERE h.Kind=? AND h.Id=?")
        .bind(Kind).bind(Id).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    Decode(&Body.ok_or_else(|| {
        Fault::New(
            "Gateway.ConfigMissing",
            "Gateway configuration does not exist",
        )
    })?)
}

pub(super) async fn Existing(
    Transaction: &mut Transaction<'_, Sqlite>,
    Kind: &str,
    Reference: &VersionRef,
) -> Result<Value> {
    // A reference by ID names the newest revision of a configuration that is not deleted.
    let Body: Option<String> = if Reference.Resolved() {
        sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind=? AND Id=? AND Revision=?")
            .bind(Kind)
            .bind(&Reference.Id)
            .bind(i64::try_from(Reference.Revision).map_err(Database)?)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
    } else {
        let Query = format!(
            "SELECT c.Body FROM Configs c WHERE c.Kind=? AND c.Id=? AND NOT {} ORDER BY c.Revision DESC LIMIT 1",
            ConfigurationRemoval::DeletedCondition
        );
        sqlx::query_scalar(&Query)
            .bind(Kind)
            .bind(&Reference.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
    };
    Decode(&Body.ok_or_else(|| {
        Fault::New(
            "Gateway.TargetMissing",
            "Referenced instance or binding does not exist",
        )
    })?)
}

async fn References(
    Transaction: &mut Transaction<'_, Sqlite>,
    Value: &GatewayConfiguration,
) -> Result<()> {
    match Value {
        GatewayConfiguration::Routes(Entry) => {
            Config(Transaction, Kinds::Policies, &Entry.Value.Policy).await?;
            for Target in &Entry.Value.Candidates {
                let (Kind, Reference) = ArmillaryCore::Gateway::TargetReference(&Target.Target);
                let Binding = Existing(Transaction, Kind, Reference).await?;
                if let GatewayTargetRef::Capability(Target) = &Target.Target
                    && Binding["Capability"]["Id"] != Target.Capability.Id.as_str()
                {
                    return Err(Invalid("Capability target disagrees with its binding"));
                }
            }
        }
        GatewayConfiguration::Consumers(Entry) => {
            Config(Transaction, Kinds::Routes, &Entry.Value.Route).await?;
        }
        GatewayConfiguration::InstancePolicies(Entry) => {
            Existing(Transaction, "Instances", &Entry.Value.Instance).await?;
            if let Some(Group) = &Entry.Value.QuotaGroup {
                Config(Transaction, Kinds::Quotas, Group).await?;
            }
        }
        GatewayConfiguration::Prices(Entry) => {
            Existing(Transaction, "Instances", &Entry.Value.Instance).await?;
        }
        _ => {}
    }
    Ok(())
}

async fn ReserveNames(
    Transaction: &mut Transaction<'_, Sqlite>,
    Value: &GatewayConfiguration,
) -> Result<()> {
    match Value {
        GatewayConfiguration::Routes(Entry) => {
            for Name in std::iter::once(&Entry.Value.Id).chain(Entry.Value.Aliases.iter()) {
                let Owner: Option<String> =
                    sqlx::query_scalar("SELECT RouteId FROM GatewayRouteNames WHERE Name=?")
                        .bind(Name)
                        .fetch_optional(&mut **Transaction)
                        .await
                        .map_err(Database)?;
                if Owner.as_deref().is_some_and(|Id| Id != Entry.Value.Id) {
                    return Err(Fault::New(
                        "Gateway.NameConflict",
                        "Route ID or alias belongs to another route",
                    ));
                }
                sqlx::query("INSERT OR IGNORE INTO GatewayRouteNames(Name,RouteId) VALUES(?,?)")
                    .bind(Name)
                    .bind(&Entry.Value.Id)
                    .execute(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            }
        }
        GatewayConfiguration::Consumers(Entry) => {
            let Conflict: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM GatewayConsumers WHERE (Consumer=? AND ConfigId!=?) OR (ConfigId=? AND Consumer!=?)")
                .bind(&Entry.Value.Consumer).bind(&Entry.Value.Id).bind(&Entry.Value.Id).bind(&Entry.Value.Consumer)
                .fetch_one(&mut **Transaction).await.map_err(Database)?;
            if Conflict != 0 {
                return Err(Fault::New(
                    "Gateway.ConsumerConflict",
                    "Consumer identity is already bound or changed",
                ));
            }
            sqlx::query("INSERT OR IGNORE INTO GatewayConsumers(Consumer,ConfigId) VALUES(?,?)")
                .bind(&Entry.Value.Consumer)
                .bind(&Entry.Value.Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        }
        GatewayConfiguration::InstancePolicies(Entry) => {
            // A policy belongs to one instance by ID; an instance has one policy.
            let Instance = &Entry.Value.Instance;
            let Conflict: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM GatewayInstances WHERE (InstanceId=? AND ConfigId!=?) OR (ConfigId=? AND InstanceId!=?)")
                .bind(&Instance.Id).bind(&Entry.Value.Id).bind(&Entry.Value.Id).bind(&Instance.Id)
                .fetch_one(&mut **Transaction).await.map_err(Database)?;
            if Conflict != 0 {
                return Err(Fault::New(
                    "Gateway.InstanceConflict",
                    "Instance has another policy, or the policy names another instance",
                ));
            }
            sqlx::query("INSERT OR IGNORE INTO GatewayInstances(InstanceId,ConfigId) VALUES(?,?)")
                .bind(&Instance.Id)
                .bind(&Entry.Value.Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        }
        _ => {}
    }
    Ok(())
}

impl Store {
    /// A gateway configuration with the resolved revision written into each reference.
    pub async fn PinnedGateway(&self, Value: GatewayConfiguration) -> Result<GatewayConfiguration> {
        let Kind = ConfigurationIdentity(&Value).0;
        let mut Body = serde_json::to_value(&Value).map_err(Database)?;
        self.PinReferences(Kind, &mut Body).await?;
        serde_json::from_value(Body).map_err(Database)
    }
    /// A gateway configuration as it is stored: references by ID, each naming a configuration that exists.
    async fn NormalizedGateway(
        &self,
        Value: &GatewayConfiguration,
    ) -> Result<GatewayConfiguration> {
        let Kind = ConfigurationIdentity(Value).0;
        let mut Body = serde_json::to_value(Value).map_err(Database)?;
        self.NormalizeReferences(Kind, &mut Body).await?;
        serde_json::from_value(Body).map_err(Database)
    }
}

#[async_trait]
impl GatewayConfigurationStore for Store {
    async fn PublishGatewayConfiguration(
        &self,
        Request: &GatewayPublishRequest,
    ) -> Result<GatewayConfiguration> {
        ValidateDocument("GatewayPublishRequest", &json!(Request)).map_err(Invalid)?;
        // A replayed operation compares with the request as it was sent.
        let Canonical = Encode(Request)?;
        let mut Request = Request.clone();
        Request.Configuration = self.NormalizedGateway(&Request.Configuration).await?;
        let Request = &Request;
        ValidateConfiguration(&Request.Configuration)?;
        if Canonical.len() > crate::Limits::GatewayConfigurationBytes {
            return Err(Invalid(format!(
                "Gateway configuration exceeds {}",
                ArmillaryCore::Limits::ByteSize(crate::Limits::GatewayConfigurationBytes)
            )));
        }
        let (Kind, Id, Revision) = ConfigurationIdentity(&Request.Configuration);
        if Some(Revision) != Request.ExpectedRevision.checked_add(1) {
            return Err(Fault::New(
                "Gateway.RevisionConflict",
                "Revision must follow the expected revision",
            ));
        }
        // Immediate transaction also serializes independent Store handles/processes.
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Prior =
            sqlx::query("SELECT Request,Response FROM GatewayConfigOperations WHERE OperationId=?")
                .bind(&Request.OperationId)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if let Some(Prior) = Prior {
            if Prior.get::<String, _>("Request") != Canonical {
                return Err(Fault::New(
                    "Gateway.OperationConflict",
                    "Operation ID was used for different content",
                ));
            }
            return Decode(Prior.get("Response"));
        }
        let Current: Option<i64> =
            sqlx::query_scalar("SELECT Revision FROM GatewayConfigHeads WHERE Kind=? AND Id=?")
                .bind(Kind)
                .bind(Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        // A configuration withdrawn with its instance continues its revisions.
        let Continued = match Current {
            Some(Revision) => Some(Revision),
            None => {
                ConfigurationRemoval::RetiredGatewayRevision(&mut Transaction, Kind, Id).await?
            }
        };
        if HeadRevision(Continued) != Request.ExpectedRevision {
            return Err(Fault::New(
                "Gateway.RevisionConflict",
                "Gateway configuration has changed",
            ));
        }
        if Current.is_some()
            && let GatewayConfiguration::Quotas(Next) = &Request.Configuration
            && let GatewayConfiguration::Quotas(Prior) =
                Latest(&mut Transaction, Kinds::Quotas, Id).await?
            && Prior.Value.Scope != Next.Value.Scope
        {
            return Err(Invalid(
                "Quota scope identity is immutable across revisions",
            ));
        }
        if Current.is_some()
            && let GatewayConfiguration::Prices(Next) = &Request.Configuration
            && let GatewayConfiguration::Prices(Prior) =
                Latest(&mut Transaction, Kinds::Prices, Id).await?
            // A price stays with its instance.
            && (Prior.Value.Instance.Id != Next.Value.Instance.Id
                || Prior.Value.Model != Next.Value.Model
                || Prior.Value.Metric != Next.Value.Metric
                || Prior.Value.Unit != Next.Value.Unit
                || Prior.Value.Currency != Next.Value.Currency)
        {
            return Err(Invalid("Price identity is immutable across revisions"));
        }
        References(&mut Transaction, &Request.Configuration).await?;
        ReserveNames(&mut Transaction, &Request.Configuration).await?;
        let Body = Encode(&Request.Configuration)?;
        sqlx::query("INSERT INTO GatewayConfigVersions(Kind,Id,Revision,Body) VALUES(?,?,?,?)")
            .bind(Kind)
            .bind(Id)
            .bind(Revision as i64)
            .bind(&Body)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        sqlx::query("INSERT INTO GatewayConfigHeads(Kind,Id,Revision) VALUES(?,?,?) ON CONFLICT(Kind,Id) DO UPDATE SET Revision=excluded.Revision")
            .bind(Kind).bind(Id).bind(Revision as i64).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query(
            "INSERT INTO GatewayConfigOperations(OperationId,Request,Response) VALUES(?,?,?)",
        )
        .bind(&Request.OperationId)
        .bind(Canonical)
        .bind(Body)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Request.Configuration.clone())
    }

    async fn GatewayConfiguration(
        &self,
        Kind: &str,
        Reference: &VersionRef,
    ) -> Result<GatewayConfiguration> {
        let Reference = self.Exact(Kind, Reference).await?;
        let Value = {
            let mut Transaction = self.Pool.begin().await.map_err(Database)?;
            Config(&mut Transaction, Kind, &Reference).await?
        };
        self.PinnedGateway(Value).await
    }

    async fn GatewayConfigurations(
        &self,
        Request: &GatewayConfigListRequest,
    ) -> Result<GatewayConfigPage> {
        ValidateDocument("GatewayConfigListRequest", &json!(Request)).map_err(Invalid)?;
        let Rows: Vec<String> = sqlx::query_scalar("SELECT v.Body FROM GatewayConfigHeads h JOIN GatewayConfigVersions v USING(Kind,Id,Revision) WHERE h.Kind=? AND h.Id>? ORDER BY h.Id LIMIT ?")
            .bind(&Request.Kind).bind(AfterIdentifier(Request.AfterId.as_deref()))
            .bind((Request.Limit+1) as i64).fetch_all(&self.Pool).await.map_err(Database)?;
        let More = Rows.len() > Request.Limit as usize;
        let Items: Vec<GatewayConfiguration> = Rows
            .iter()
            .take(Request.Limit as usize)
            .map(|Request| Decode(Request))
            .collect::<Result<_>>()?;
        let NextId = if More {
            Items
                .last()
                .map(|Value| ConfigurationIdentity(Value).1.to_string())
        } else {
            None
        };
        Ok(GatewayConfigPage { Items, NextId })
    }

    async fn GatewayRouteNamed(&self, Name: &str) -> Result<GatewayRoute> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Id: Option<String> =
            sqlx::query_scalar("SELECT RouteId FROM GatewayRouteNames WHERE Name=?")
                .bind(Name)
                .fetch_optional(&mut *Transaction)
                .await
                .map_err(Database)?;
        let Id =
            Id.ok_or_else(|| Fault::New("Gateway.RouteUnknown", "Route name is not configured"))?;
        let Latest = Latest(&mut Transaction, Kinds::Routes, &Id).await?;
        drop(Transaction);
        let GatewayConfiguration::Routes(Entry) = self.PinnedGateway(Latest).await? else {
            return Err(Database("Invalid route record"));
        };
        if Name != Entry.Value.Id && !Entry.Value.Aliases.iter().any(|Value| Value == Name) {
            return Err(Fault::New(
                "Gateway.AliasRetired",
                "Route alias is retired and cannot be reused",
            ));
        }
        Ok(Entry.Value)
    }

    async fn GatewayConsumer(&self, Consumer: &str) -> Result<Option<GatewayConsumerBinding>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Id: Option<String> =
            sqlx::query_scalar("SELECT ConfigId FROM GatewayConsumers WHERE Consumer=?")
                .bind(Consumer)
                .fetch_optional(&mut *Transaction)
                .await
                .map_err(Database)?;
        let Some(Id) = Id else { return Ok(None) };
        let Latest = Latest(&mut Transaction, Kinds::Consumers, &Id).await?;
        drop(Transaction);
        let GatewayConfiguration::Consumers(Entry) = self.PinnedGateway(Latest).await? else {
            return Err(Database("Invalid consumer record"));
        };
        Ok(Some(Entry.Value))
    }

    async fn GatewayInstancePolicy(
        &self,
        Instance: &VersionRef,
    ) -> Result<Option<GatewayInstancePolicy>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Id: Option<String> =
            sqlx::query_scalar("SELECT ConfigId FROM GatewayInstances WHERE InstanceId=?")
                .bind(&Instance.Id)
                .fetch_optional(&mut *Transaction)
                .await
                .map_err(Database)?;
        let Some(Id) = Id else { return Ok(None) };
        let Latest = Latest(&mut Transaction, Kinds::InstancePolicies, &Id).await?;
        drop(Transaction);
        let GatewayConfiguration::InstancePolicies(Entry) = self.PinnedGateway(Latest).await?
        else {
            return Err(Database("Invalid instance policy record"));
        };
        Ok(Some(Entry.Value))
    }
}
