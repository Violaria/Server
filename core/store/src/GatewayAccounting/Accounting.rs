use super::*;

use ArmillaryServerPorts::Gateway::PriceBook;

pub(super) async fn Prices(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
    Bound: Option<&CostBound>,
) -> Result<(Vec<GatewayPrice>, Option<GatewayPricePlan>)> {
    let Target = &Attempt.Decision.Target;
    let At = Attempt.CreatedAtUnixMs;
    let Overrides = Candidates(
        Transaction,
        &Target.Instance.Id,
        Some(&Target.Driver),
        Target.Model.as_deref(),
        At as i64,
    )
    .await?;
    let (Prices, mut Plan) = PriceBook::Freeze(
        &Target.Driver,
        Target.Model.as_deref(),
        At,
        Overrides,
        Bound,
    )?;
    let mut Prices = Prices;
    if Target.Driver == "Armillary"
        && let Some(Model) = &Target.Model
    {
        let (Kind, Ref) = ArmillaryServerPorts::Gateway::TargetVersion(&Target.Target);
        let Binding = Gateway::Existing(Transaction, Kind, Ref).await?;
        let Contract: ModelContract =
            serde_json::from_value(Binding["Parameters"]["Contract"].clone())
                .map_err(|_| Invalid("Missing imported model terms"))?;
        if let Some(Terms) = Contract.Terms
            && let Some(First) = Terms.first()
        {
            // A pooled route has a safe single local rate only when all candidates agree.
            if Terms
                .iter()
                .all(|T| T.Prices == First.Prices && T.Plan == First.Plan)
            {
                let Local = Prices.clone();
                for (Index, P) in First.Prices.iter().enumerate() {
                    if Local.iter().any(|L| {
                        L.Metric == P.Metric
                            && L.Unit == P.Unit
                            && L.Currency == P.Currency
                            && L.When.is_none()
                    }) {
                        continue;
                    }
                    let mut P = P.clone();
                    P.Model = Some(Model.clone());
                    P.ModelPattern = None;
                    P.Id = format!("upstream{Index}");
                    P.Instance = Some(ConfigRef {
                        Id: Target.Instance.Id.clone(),
                    });
                    P.Scope = Some("Instance".into());
                    P.Provider = None;
                    Prices.push(P);
                }
                if let Some(Imported) = &First.Plan {
                    Plan = Some(Imported.clone());
                }
            }
        }
    }
    Billing::Pin(Transaction, &Target.Instance, &mut Plan).await?;
    Ok((Prices, Plan))
}

/// Model change drafts only replace unconditional instance prices. Provider
/// rules, patterns and scheduled conditions keep their own revision streams.
pub(crate) async fn ModelPrices(
    Tx: &mut Transaction<'_, Sqlite>,
    Instance: &str,
    Model: Option<&str>,
    At: i64,
) -> Result<Vec<GatewayPrice>> {
    let mut Prices = Candidates(Tx, Instance, None, Model, At).await?;
    Prices.retain(|P| P.ModelPattern.is_none() && P.When.is_none() && P.Multiplier.is_none());
    let (mut Selected, _) = PriceBook::Freeze("", Model, At as u64, Prices, None)?;
    // Model-change results have always been ordered by line identity.
    Selected
        .sort_by(|A, B| (&A.Metric, &A.Unit, &A.Currency).cmp(&(&B.Metric, &B.Unit, &B.Currency)));
    Ok(Selected)
}

pub(crate) async fn Candidates(
    Tx: &mut Transaction<'_, Sqlite>,
    Instance: &str,
    Driver: Option<&str>,
    Model: Option<&str>,
    At: i64,
) -> Result<Vec<GatewayPrice>> {
    // Restrict the window to active heads. A retired price cannot leak into
    // a later instance that reuses its name. A future revision is not active.
    let Driver = match Driver {
        Some("Seed-Images" | "Seed-Video") => Some("Seed"),
        Other => Other,
    };
    let Rows:Vec<String>=sqlx::query_scalar("WITH eligible AS (
        SELECT v.Body,ROW_NUMBER() OVER (PARTITION BY v.Id ORDER BY v.Revision DESC) AS N
        FROM GatewayConfigVersions v JOIN GatewayConfigHeads h ON h.Kind=v.Kind AND h.Id=v.Id
        WHERE v.Kind=? AND (json_extract(v.Body,'$.Value.Instance.Id')=? OR json_extract(v.Body,'$.Value.Provider')=?)
          AND json_extract(v.Body,'$.Value.EffectiveFromUnixMs')<=?
          AND (json_extract(v.Body,'$.Value.EffectiveUntilUnixMs') IS NULL OR json_extract(v.Body,'$.Value.EffectiveUntilUnixMs')>?)
          AND (json_extract(v.Body,'$.Value.Model') IS NULL OR json_extract(v.Body,'$.Value.Model')=?)
          AND (json_extract(v.Body,'$.Value.ModelPattern') IS NULL OR instr(?,rtrim(json_extract(v.Body,'$.Value.ModelPattern'),'*'))=1)
        ) SELECT Body FROM eligible WHERE N=1 ORDER BY json_extract(Body,'$.Value.Id') LIMIT 129")
        .bind(Kinds::Prices).bind(Instance).bind(Driver).bind(At).bind(At).bind(Model).bind(Model)
        .fetch_all(&mut **Tx).await.map_err(Database)?;
    if Rows.len() > 128 {
        return Err(Invalid("Too many applicable price records"));
    }
    Rows.iter()
        .map(|Row| {
            let GatewayConfiguration::Prices(Config) = Decode(Row)? else {
                return Err(Invalid("Expected price"));
            };
            Ok(Config.Value)
        })
        .collect()
}

pub(super) async fn Observed(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<Option<GatewayUsage>> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayUsageObservations WHERE AttemptId=?")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Body.as_deref().map(Decode).transpose()
}
pub(super) async fn Observe(Store: &Store, Id: &str, Usage: &GatewayUsage) -> Result<()> {
    ArmillaryServerPorts::Gateway::ValidateUsage(Usage)?;
    let mut Usage = ArmillaryServerPorts::Gateway::Accounting::Partial(Usage);
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    let Attempt = AttemptTransaction(&mut Transaction, Id).await?;
    let Accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=?)")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Remote: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM GatewayRemoteOperations WHERE AttemptId=?)",
    )
    .bind(Id)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if Accepted
        || !(matches!(
            Attempt.State,
            GatewayAttemptState::Dispatched | GatewayAttemptState::Streaming
        ) || (Attempt.State == GatewayAttemptState::Uncertain
            && (Remote || Attempt.RemoteCapabilityId.is_some())))
    {
        return Err(Fault::New(
            "Gateway.State",
            "Usage observation cannot change a terminal result",
        ));
    }
    // Missing fields in a later metadata frame cannot erase earlier evidence.
    if let Some(Old) = Observed(&mut Transaction, Id).await? {
        if Usage.ReportedTier.is_none() {
            Usage.ReportedTier = Old.ReportedTier;
        }
        if Usage.Raw.is_none() {
            Usage.Raw = Old.Raw;
        }
        for Prior in Old.Quantities {
            match Usage
                .Quantities
                .iter_mut()
                .find(|Quantity| Quantity.Metric == Prior.Metric)
            {
                Some(Quantity)
                    if Quantity.Quantity.is_none()
                        && Quantity.Unit == Prior.Unit
                        && Quantity.IncludedIn == Prior.IncludedIn =>
                {
                    *Quantity = Prior
                }
                None => Usage.Quantities.push(Prior),
                _ => {}
            }
        }
        // An earlier part cannot exceed the total a later frame reports for its parent.
        let Totals: Vec<_> = Usage
            .Quantities
            .iter()
            .map(|Q| (Q.Metric.clone(), Q.Quantity.clone()))
            .collect();
        Usage.Quantities.retain(|Quantity| {
            let (Some(Parent), Some(Child)) = (&Quantity.IncludedIn, &Quantity.Quantity) else {
                return true;
            };
            let Total = Totals
                .iter()
                .find(|(Metric, _)| Metric == Parent)
                .and_then(|(_, Total)| Total.as_ref());
            match (
                Child.parse::<ArmillaryServerPorts::Gateway::Amount::Amount>(),
                Total.map(|Total| Total.parse::<ArmillaryServerPorts::Gateway::Amount::Amount>()),
            ) {
                (Ok(Child), Some(Ok(Total))) => Child <= Total,
                _ => true,
            }
        });
        ArmillaryServerPorts::Gateway::ValidateUsage(&Usage)?;
    }
    sqlx::query("INSERT INTO GatewayUsageObservations(AttemptId,Body) VALUES(?,?) ON CONFLICT(AttemptId) DO UPDATE SET Body=excluded.Body")
        .bind(Id).bind(Bounded(&Usage,crate::Limits::GatewayUsageObservationBytes)?).execute(&mut **Transaction).await.map_err(Database)?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
pub(super) async fn Status(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
) -> Result<GatewayAccountingStatus> {
    let Issue: Option<String> =
        sqlx::query_scalar("SELECT AccountingError FROM GatewayAttempts WHERE Id=?")
            .bind(&Attempt.AttemptId)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Rows: Vec<String> = sqlx::query_scalar("SELECT Body FROM GatewayReservations WHERE AttemptId=? AND Status IN ('Held','Unknown') ORDER BY GroupId,Metric,Unit,Currency LIMIT 64")
        .bind(&Attempt.AttemptId).fetch_all(&mut **Transaction).await.map_err(Database)?;
    Ok(GatewayAccountingStatus {
        Pending: Issue.is_some(),
        Issue,
        UnresolvedReservations: Rows
            .iter()
            .map(|Encoded| Decode(Encoded))
            .collect::<Result<Vec<_>>>()?,
        ObservedUsage: Observed(Transaction, &Attempt.AttemptId).await?,
    })
}

/// The public terms contain no upstream account name, credential reference or endpoint.
impl Store {
    pub async fn ModelTerms(
        &self,
        Snapshot: &GatewayRouteSnapshot,
        At: u64,
    ) -> Result<Vec<ModelCandidateTerms>> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let mut Terms = Vec::new();
        for Candidate in &Snapshot.Targets {
            let GatewayFrozenTarget::Model(Target) = Candidate else {
                continue;
            };
            let ResolvedModel { Instance, Binding } = &Target.Model;
            let Provider = &Instance.Driver;
            let Model = &Binding.ProviderModel;
            if Provider == "Armillary" {
                let Contract: ModelContract =
                    serde_json::from_value(Binding.Parameters["Contract"].clone())
                        .map_err(|_| Invalid("Missing upstream contract"))?;
                for mut Term in Contract.Terms.into_iter().flatten() {
                    Term.Candidate = Target.Id.clone();
                    Terms.push(Term);
                }
                continue;
            }
            let Choices = Candidates(
                &mut Tx,
                &Instance.Id,
                Some(Provider),
                Some(Model),
                At as i64,
            )
            .await?;
            let (mut Prices, mut Plan) =
                PriceBook::Freeze(Provider, Some(Model), At, Choices, None)?;
            Billing::Pin(
                &mut Tx,
                &VersionRef {
                    Id: Instance.Id.clone(),
                    Revision: Instance.Revision,
                },
                &mut Plan,
            )
            .await?;
            for (Index, Price) in Prices.iter_mut().enumerate() {
                Price.Id = format!("line{Index}");
                if Price.Instance.is_some() {
                    Price.Instance = Some(ConfigRef {
                        Id: Target.Id.clone(),
                    });
                }
            }
            let NativeTools = Binding.Parameters["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|Tool| {
                    let Tool = Tool
                        .get("name")
                        .or_else(|| Tool.get("type"))
                        .and_then(Value::as_str)
                        .or_else(|| Tool.as_object()?.keys().next().map(String::as_str))?;
                    Some(NativeToolPermission {
                        Driver: Provider.clone(),
                        Tool: Tool.into(),
                    })
                })
                .collect();
            Terms.push(ModelCandidateTerms {
                Candidate: Target.Id.clone(),
                Model: Model.clone(),
                Prices,
                Plan,
                NativeTools,
            });
        }
        Tx.commit().await.map_err(Database)?;
        Ok(Terms)
    }
}
