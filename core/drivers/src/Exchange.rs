//! Fetch one public USD table. No user, provider or budget data leaves the Host.
use crate::{BoundedBody, Fault, HttpTransport, Result};
use ArmillaryProtocol::{GatewayBillingRule, GatewayCurrencyPair};
use ArmillaryServerPorts::Gateway::Amount::Amount;
use serde_json::Value;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

const Feed: &str = "https://api.exchangerate.fun/latest?base=USD";
const Source: &str = "https://exchangerate.fun/";
#[derive(Default)]
pub struct ExchangeFeed {
    Cache: Mutex<Option<(Instant, Value)>>,
}
fn Missing() -> Fault {
    Fault::New(
        "Gateway.ExchangeRateMissing",
        "No current reference rate for the selected currency pair",
    )
}
fn Units(Data: &Value, Code: &str) -> Result<u128> {
    if Code == "USD" {
        return Ok(1_000_000_000_000);
    }
    let Text = Data["rates"][Code]
        .as_number()
        .ok_or_else(Missing)?
        .to_string();
    let Rate: Amount = Text.parse().map_err(|_| Missing())?;
    let Parts = Rate
        .MulCeil(Amount::from(1_000_000_000_000), 0)?
        .Integer()?;
    if Parts == 0 {
        return Err(Missing());
    }
    Ok(u128::from(Parts))
}
fn Quote(Data: &Value, Pair: &GatewayCurrencyPair, Now: u64) -> Result<GatewayBillingRule> {
    let Time = Data["timestamp"]
        .as_u64()
        .and_then(|T| T.checked_mul(1000))
        .ok_or_else(Missing)?;
    if Data["base"] != "USD" || Time > Now || Now - Time > 3 * 3_600_000 || Pair.From == Pair.To {
        return Err(Missing());
    }
    let From = Units(Data, &Pair.From)?;
    let Scale = 1_000_000_000_000u128;
    let Rate = (Units(Data, &Pair.To)? * Scale + From / 2) / From;
    if Rate == 0 {
        return Err(Missing());
    }
    let Factor: Amount = format!("{}.{:012}", Rate / Scale, Rate % Scale).parse()?;
    Ok(GatewayBillingRule {
        Kind: "ExchangeRates".into(),
        Revision: 1,
        From: Some(Pair.From.clone()),
        To: Some(Pair.To.clone()),
        Source: Some(Source.into()),
        Rate: Some(Factor.to_string()),
        EffectiveFromUnixMs: Some(Time),
        ReportingCurrency: None,
        InstanceId: None,
        BillingCurrency: None,
    })
}
impl ExchangeFeed {
    pub async fn Lookup(
        &self,
        Http: &HttpTransport,
        Pair: &GatewayCurrencyPair,
    ) -> Result<GatewayBillingRule> {
        let mut Cache = self.Cache.lock().await;
        let Now = || chrono::Utc::now().timestamp_millis() as u64;
        if let Some((At, Data)) = Cache.as_ref()
            && At.elapsed() < Duration::from_secs(if Data.is_null() { 30 } else { 300 })
        {
            return Quote(Data, Pair, Now());
        }
        *Cache = Some((Instant::now(), Value::Null));
        let R = Http
            .ClientFor(Feed)
            .get(Feed)
            .timeout(Duration::from_secs(8))
            .send()
            .await
            .map_err(|_| Missing())?
            .error_for_status()
            .map_err(|_| Missing())?;
        let Bytes = BoundedBody(R, 65536).await.map_err(|_| Missing())?;
        let Data = serde_json::from_slice(&Bytes).map_err(|_| Missing())?;
        let Result = Quote(&Data, Pair, Now());
        *Cache = Some((Instant::now(), Data));
        Result
    }
}
#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn CrossRatesRefuseOldFutureUnknownAndZeroQuotes() {
        let D = serde_json::json!({"base":"USD","timestamp":36000,"rates":{"CNY":7.2,"GBP":0.8,"BAD":0}});
        let Pair = |Code: &str| GatewayCurrencyPair {
            From: Code.into(),
            To: "CNY".into(),
        };
        assert_eq!(
            Quote(&D, &Pair("GBP"), 36000000).unwrap().Rate.as_deref(),
            Some("9")
        );
        assert_eq!(
            Quote(&D, &Pair("USD"), 36000000).unwrap().Rate.as_deref(),
            Some("7.2")
        );
        for Code in ["BAD", "XXX", "CNY"] {
            assert!(Quote(&D, &Pair(Code), 36000000).is_err())
        }
        for Now in [0, 48000000] {
            assert!(Quote(&D, &Pair("GBP"), Now).is_err())
        }
    }
}
