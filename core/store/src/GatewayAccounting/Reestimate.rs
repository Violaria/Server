//! Re-estimation appends evidence alongside an accepted attempt. It never
//! changes the original response, its settlement, reservations or quota facts.
use super::*;
use ArmillaryServerPorts::Gateway::{Accounting::AttemptEstimate, PriceBook};
impl Store {
    pub async fn ReviewPricing(
        &self,
        Request: GatewayPricingRange,
        Apply: bool,
    ) -> Result<GatewayPricingReview> {
        ValidateDocument("GatewayPricingRange", &json!(Request)).map_err(Invalid)?;
        if Request.FromUnixMs >= Request.UntilUnixMs {
            return Err(Invalid("Expected an increasing time range"));
        }
        if Apply {
            let mut T = self
                .Write
                .BeginImmediate(&self.Pool)
                .await
                .map_err(Database)?;
            let Review = Review(&mut T, Request, true).await?;
            T.Commit().await.map_err(Database)?;
            Ok(Review)
        } else {
            let mut T = self.Pool.begin().await.map_err(Database)?;
            Review(&mut T, Request, false).await
        }
    }
}
async fn Review(
    T: &mut Transaction<'_, Sqlite>,
    Request: GatewayPricingRange,
    Apply: bool,
) -> Result<GatewayPricingReview> {
    let Rows=sqlx::query("SELECT a.Sequence,a.Body FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId
 WHERE a.Sequence>? AND a.CreatedMs>=? AND a.CreatedMs<? AND a.State='Settled'
 AND json_extract(c.Body,'$.Spec.Intent.Purpose') NOT IN ('Measure','Probe')
 AND json_extract(a.Body,'$.Decision.Target.Model') IS NOT NULL
 AND json_extract(a.Body,'$.DispatchEvidence')='ResponseAccepted'
 AND json_array_length(a.Body,'$.Usage.Quantities')>0
 AND (? IS NULL OR json_extract(a.Body,'$.Decision.Target.Driver')=?)
 AND (? IS NULL OR json_extract(a.Body,'$.Decision.Target.Model')=?)
 AND NOT EXISTS(SELECT 1 FROM json_each(a.Body,'$.Costs') WHERE json_extract(value,'$.Amount') IS NOT NULL)
 AND NOT EXISTS(SELECT 1 FROM GatewayReestimates WHERE AttemptId=a.Id)
 ORDER BY a.Sequence LIMIT 201")
 .bind(Request.AfterSequence.map_or(0,|V|V as i64)).bind(Request.FromUnixMs as i64).bind(Request.UntilUnixMs as i64)
 .bind(&Request.Provider).bind(&Request.Provider).bind(&Request.Model).bind(&Request.Model)
 .fetch_all(&mut **T).await.map_err(Database)?;
    let NextSequence = (Rows.len() > 200).then(|| Rows[199].get::<i64, _>("Sequence") as u64);
    let At = chrono::Utc::now().timestamp_millis() as u64;
    let mut Groups = BTreeMap::new();
    for Row in Rows.into_iter().take(200) {
        let A: GatewayAttempt = Decode(Row.get("Body"))?;
        let Target = &A.Decision.Target;
        let Provider = Target.Driver.clone();
        let Model = Target
            .Model
            .clone()
            .ok_or_else(|| Invalid("Missing model"))?;
        let G = Groups
            .entry((Provider.clone(), Model.clone()))
            .or_insert(GatewayPricingGroup {
                Provider,
                Model,
                Missing: 0,
                Eligible: 0,
                Recorded: 0,
            });
        G.Missing += 1;
        let Some(Record) = Estimate(T, &A, At).await? else {
            continue;
        };
        G.Eligible += 1;
        if Apply {
            ValidateDocument("GatewayReestimate", &json!(Record)).map_err(Invalid)?;
            sqlx::query("INSERT INTO GatewayReestimates(AttemptId,Body) VALUES(?,?)")
                .bind(&A.AttemptId)
                .bind(Bounded(&Record, crate::Limits::GatewayRecordBytes)?)
                .execute(&mut **T)
                .await
                .map_err(Database)?;
            G.Recorded += 1;
        }
    }
    Ok(GatewayPricingReview {
        Request,
        Groups: Groups.into_values().collect(),
        NextSequence,
    })
}
async fn Estimate(
    T: &mut Transaction<'_, Sqlite>,
    A: &GatewayAttempt,
    At: u64,
) -> Result<Option<GatewayReestimate>> {
    let U = A.Usage.as_ref().ok_or_else(|| Invalid("Missing usage"))?;
    let Target = &A.Decision.Target;
    let Model = Target.Model.as_deref();
    let Overrides = Accounting::Candidates(
        T,
        &Target.Instance.Id,
        Some(&Target.Driver),
        Model,
        At as i64,
    )
    .await?;
    let Bound = CostBound {
        RequestedTier: A.PricePlan.as_ref().and_then(|P| P.RequestedTier.clone()),
        Batch: A.PricePlan.as_ref().is_some_and(|P| P.Batch),
        ..Default::default()
    };
    let (Prices, mut Plan) = PriceBook::Freeze(&Target.Driver, Model, At, Overrides, Some(&Bound))?;
    Billing::Pin(T, &Target.Instance, &mut Plan).await?;
    let mut Copy = A.clone();
    Copy.PricePlan = Plan.clone();
    Copy.PriceSnapshot = Some(Prices.clone());
    let mut Costs = AttemptEstimate(&Copy, U)?;
    Billing::Convert(T, &Copy, &mut Costs, At).await?;
    if Costs.is_empty()
        || Costs.iter().any(|C| {
            C.Provenance != "Estimated"
                || C.Amount.is_none()
                || C.Conversion
                    .as_ref()
                    .is_some_and(|X| X.ReportingAmount.is_none())
        })
    {
        return Ok(None);
    }
    Ok(Some(GatewayReestimate {
        AtUnixMs: At,
        Costs,
        PriceSnapshot: Prices,
        PricePlan: Plan,
    }))
}
