//! The ledger pins prices and settles the same attempt and execution account
//! in a storage transaction. Never maintain a second balance in memory.
use crate::*;
use ArmillaryServerPorts::Gateway::Ledger::*;

pub struct AccountingService {
    Ledger: Arc<dyn GatewayLedger>,
}
impl AccountingService {
    pub(super) fn New(Ledger: Arc<dyn GatewayLedger>) -> Self {
        Self { Ledger }
    }
    pub async fn Usage(&self, Query: &GatewayUsageQuery) -> Result<GatewayUsagePage> {
        self.Ledger.GatewayUsage(Query).await
    }
    pub(crate) async fn Reserve(&self, Admission: &Admission) -> Result<GatewayAttempt> {
        self.Ledger.PrepareGatewayAttempt(Admission).await
    }
    pub(crate) async fn Requirements(
        &self,
        Decision: &GatewayRouteDecision,
    ) -> Result<Vec<GatewayQuotaGroup>> {
        self.Ledger.GatewayQuotaRequirements(Decision).await
    }
    pub(crate) async fn Estimates(
        &self,
        Decision: &GatewayRouteDecision,
        Purpose: GatewayPurpose,
        MeasurementUsage: &GatewayUsage,
        ContextLimit: u64,
        OutputLimit: u64,
    ) -> Result<Vec<QuotaEstimate>> {
        let mut Estimates = Vec::new();
        for Group in self.Requirements(Decision).await? {
            for Limit in &Group.Limits {
                // Storage bounds cost limits at the prices it pins for the attempt.
                if ArmillaryServerPorts::Gateway::CostQuotas::IsCostLimit(Limit) {
                    continue;
                }
                let Quantity=if Limit.Currency.is_none() && Limit.Unit=="Token" && ["Input","Output"].contains(&Limit.Metric.as_str()) {
                    if Purpose==GatewayPurpose::Measure {
                        MeasurementUsage.Quantities.iter().find(|Quantity|Quantity.Metric==Limit.Metric && Quantity.Unit==Limit.Unit && Quantity.Provenance==GatewayUsageProvenance::Reported).and_then(|Quantity|Quantity.Quantity.clone())
                    } else { Some(if Limit.Metric=="Output" {OutputLimit} else {ContextLimit}.to_string()) }
                } else {None}.ok_or_else(||Fault::New("Gateway.QuotaEstimateUnavailable","This native operation has no conservative bound for a required quota metric").Param("Metric",Limit.Metric.clone()).Param("Unit",Limit.Unit.clone()))?;
                Estimates.push(QuotaEstimate {
                    Group: VersionRef {
                        Id: Group.Id.clone(),
                        Revision: Group.Revision,
                    },
                    LimitId: Limit.Id.clone(),
                    Quantity,
                });
            }
        }
        Ok(Estimates)
    }
}
