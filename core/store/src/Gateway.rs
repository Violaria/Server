//! Versioned Model Gateway Core configuration. No transport, secret loading or live selection.
use super::*;
use ArmillaryServerPorts::Gateway::{
    ConfigurationIdentity, GatewayConfigurationStore, Invalid, Kinds, ValidateConfiguration,
};

pub(super) async fn Config(
    Transaction: &mut Transaction<'_, Sqlite>,
    Kind: &str,
    Reference: &VersionRef,
) -> Result<GatewayConfiguration> {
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

/// The exact revision of a configuration a gateway target names.
pub(super) async fn Existing(
    Transaction: &mut Transaction<'_, Sqlite>,
    Kind: &str,
    Reference: &VersionRef,
) -> Result<Value> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind=? AND Id=? AND Revision=?")
            .bind(Kind)
            .bind(&Reference.Id)
            .bind(i64::try_from(Reference.Revision).map_err(Database)?)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Decode(&Body.ok_or_else(TargetMissing)?)
}

/// The newest revision of a configuration a gateway configuration names by
/// ID, unless the configuration is deleted.
pub(super) async fn Live(
    Transaction: &mut Transaction<'_, Sqlite>,
    Kind: &str,
    Reference: &ConfigRef,
) -> Result<Value> {
    let Query = format!(
        "SELECT c.Body FROM Configs c WHERE c.Kind=? AND c.Id=? AND NOT {} ORDER BY c.Revision DESC LIMIT 1",
        ConfigurationRemoval::DeletedCondition
    );
    let Body: Option<String> = sqlx::query_scalar(&Query)
        .bind(Kind)
        .bind(&Reference.Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
    Decode(&Body.ok_or_else(TargetMissing)?)
}

fn TargetMissing() -> Fault {
    Fault::New(
        "Gateway.TargetMissing",
        "Referenced instance or binding does not exist",
    )
}

async fn References(
    Transaction: &mut Transaction<'_, Sqlite>,
    Value: &GatewayConfiguration,
) -> Result<()> {
    match Value {
        GatewayConfiguration::Routes(Entry) => {
            Latest(Transaction, Kinds::Policies, &Entry.Value.Policy.Id).await?;
            for Target in &Entry.Value.Candidates {
                let (Kind, Reference) =
                    ArmillaryServerPorts::Gateway::TargetReference(&Target.Target);
                let Binding = Live(Transaction, Kind, Reference).await?;
                if let GatewayTargetRef::Capability(Target) = &Target.Target
                    && Binding["Capability"]["Id"] != Target.Capability.Id.as_str()
                {
                    return Err(Invalid("Capability target disagrees with its binding"));
                }
            }
        }
        GatewayConfiguration::Consumers(Entry) => {
            Latest(Transaction, Kinds::Routes, &Entry.Value.Route.Id).await?;
        }
        GatewayConfiguration::InstancePolicies(Entry) => {
            Live(Transaction, "Instances", &Entry.Value.Instance).await?;
            if let Some(Group) = &Entry.Value.QuotaGroup {
                Latest(Transaction, Kinds::Quotas, &Group.Id).await?;
            }
        }
        GatewayConfiguration::Prices(Entry) => {
            let Price = &Entry.Value;
            let Driver = if let Some(Instance) = &Price.Instance {
                let Body = Live(Transaction, "Instances", Instance).await?;
                Body["Driver"]
                    .as_str()
                    .ok_or_else(|| Invalid("Missing instance driver"))?
                    .to_string()
            } else {
                Price
                    .Provider
                    .clone()
                    .ok_or_else(|| Invalid("Price needs an owner"))?
            };
            ArmillaryServerPorts::Gateway::PriceBook::ValidateOverride(&Driver, Price)?;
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

mod ModelChange;
pub use ModelChange::ModelChangePlan;

async fn AppendVersion(
    Transaction: &mut Transaction<'_, Sqlite>,
    Configuration: &GatewayConfiguration,
) -> Result<String> {
    let (Kind, Id, Revision) = ConfigurationIdentity(Configuration);
    References(Transaction, Configuration).await?;
    ReserveNames(Transaction, Configuration).await?;
    let Body = Encode(Configuration)?;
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
    Ok(Body)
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
        self.CheckReferences(
            ConfigurationIdentity(&Request.Configuration).0,
            &serde_json::to_value(&Request.Configuration).map_err(Database)?,
        )
        .await?;
        ValidateConfiguration(&Request.Configuration)?;
        if Canonical.len() > crate::Limits::GatewayConfigurationBytes {
            return Err(Invalid(format!(
                "Gateway configuration exceeds {}",
                ArmillaryServerPorts::Limits::ByteSize(crate::Limits::GatewayConfigurationBytes)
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
            && (Prior.Value.Instance != Next.Value.Instance
                || Prior.Value.Provider != Next.Value.Provider
                || Prior.Value.ModelPattern != Next.Value.ModelPattern
                || Prior.Value.When != Next.Value.When
                || Prior.Value.Model != Next.Value.Model
                || Prior.Value.Metric != Next.Value.Metric
                || Prior.Value.Unit != Next.Value.Unit
                || Prior.Value.Currency != Next.Value.Currency)
        {
            return Err(Invalid("Price identity is immutable across revisions"));
        }
        let Body = AppendVersion(&mut Transaction, &Request.Configuration).await?;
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
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Config(&mut Transaction, Kind, Reference).await
    }

    async fn ResolvedGatewayConfiguration(
        &self,
        Kind: &str,
        Reference: &ConfigRef,
    ) -> Result<GatewayConfiguration> {
        let Reference = self.Exact(Kind, Reference).await?;
        let Value = self.GatewayConfiguration(Kind, &Reference).await?;
        self.RecordReferences(Kind, &serde_json::to_value(&Value).map_err(Database)?)
            .await?;
        Ok(Value)
    }

    async fn GatewayConfigurations(
        &self,
        Request: &GatewayConfigListRequest,
    ) -> Result<GatewayConfigPage> {
        ValidateDocument("GatewayConfigListRequest", &json!(Request)).map_err(Invalid)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Rows: Vec<String> = sqlx::query_scalar("SELECT v.Body FROM GatewayConfigHeads h JOIN GatewayConfigVersions v USING(Kind,Id,Revision) WHERE h.Kind=? AND h.Id>? ORDER BY h.Id LIMIT ?")
            .bind(&Request.Kind).bind(AfterIdentifier(Request.AfterId.as_deref()))
            .bind((Request.Limit+1) as i64).fetch_all(&mut *Transaction).await.map_err(Database)?;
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
        let Budgets = if Request.Kind == Kinds::Quotas {
            Some(
                crate::GatewayAccounting::Quota::Balances(
                    &mut Transaction,
                    &Items,
                    chrono::Utc::now().timestamp_millis() as u64,
                )
                .await?,
            )
        } else {
            None
        };
        Ok(GatewayConfigPage {
            Items,
            NextId,
            Budgets,
        })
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
        let GatewayConfiguration::Routes(Entry) =
            Latest(&mut Transaction, Kinds::Routes, &Id).await?
        else {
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
        let GatewayConfiguration::Consumers(Entry) =
            Latest(&mut Transaction, Kinds::Consumers, &Id).await?
        else {
            return Err(Database("Invalid consumer record"));
        };
        Ok(Some(Entry.Value))
    }

    async fn GatewayInstancePolicy(&self, Instance: &str) -> Result<Option<GatewayInstancePolicy>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Id: Option<String> =
            sqlx::query_scalar("SELECT ConfigId FROM GatewayInstances WHERE InstanceId=?")
                .bind(Instance)
                .fetch_optional(&mut *Transaction)
                .await
                .map_err(Database)?;
        let Some(Id) = Id else { return Ok(None) };
        let GatewayConfiguration::InstancePolicies(Entry) =
            Latest(&mut Transaction, Kinds::InstancePolicies, &Id).await?
        else {
            return Err(Database("Invalid instance policy record"));
        };
        Ok(Some(Entry.Value))
    }
}
