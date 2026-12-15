//! Refresh only pairs an administrator explicitly enrolled.
use super::*;
impl GatewayService {
    pub(super) async fn ExchangeQuote(
        &self,
        Pair: GatewayCurrencyPair,
        Save: bool,
    ) -> Result<GatewayBillingRule> {
        let mut Quote = self.Feed.Lookup(&self.Driver.Transport, &Pair).await?;
        let Settings = self.Store.BillingSettings().await?;
        if let Some(Prev) = Settings
            .Rates
            .iter()
            .find(|R| R.From == Quote.From && R.To == Quote.To)
        {
            if Prev.Source == Quote.Source
                && Prev.EffectiveFromUnixMs == Quote.EffectiveFromUnixMs
                && Prev.Rate == Quote.Rate
            {
                return Ok(Prev.clone());
            }
            Quote.Revision = Prev.Revision + 1;
        }
        if Save {
            self.Store.PublishBilling(Quote).await
        } else {
            Ok(Quote)
        }
    }
    pub(crate) fn StartExchangeRefresh(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        self.Tasks.spawn(async move {
            let mut Timer = tokio::time::interval(std::time::Duration::from_secs(900));
            Timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {biased;_=Shutdown.cancelled()=>break,_=Timer.tick()=>{}}
                let Some(G) = Weak.upgrade() else { break };
                let Ok(S) = G.Store.BillingSettings().await else {
                    continue;
                };
                for R in S.Rates {
                    if R.Source.as_deref() != Some("https://exchangerate.fun/") {
                        continue;
                    }
                    let (Some(From), Some(To)) = (R.From, R.To) else {
                        continue;
                    };
                    let Pair = GatewayCurrencyPair { From, To };
                    tokio::select! {
                        biased;
                        _=Shutdown.cancelled()=>return,
                        Result=G.ExchangeQuote(Pair,true)=>if let Err(Fault)=Result{
                            eprintln!("Automatic currency refresh failed: {}",Fault.Code);
                            break
                        }
                    }
                }
            }
        });
    }
}
