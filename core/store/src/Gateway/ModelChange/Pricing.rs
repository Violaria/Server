use super::*;

fn Configuration(Price: GatewayPrice) -> GatewayConfiguration {
    GatewayConfiguration::Prices(GatewayPriceConfig {
        Kind: Kinds::Prices.into(),
        Value: Price,
    })
}

fn Key(P: &GatewayPrice) -> (&str, &str, &str) {
    (&P.Metric, &P.Unit, &P.Currency)
}

/// Overlay model-specific drafts on effective prices. Never modify an instance
/// default, a scheduled revision, or a rate owned by a different model.
pub(super) async fn Overlay(
    Tx: &mut Transaction<'_, Sqlite>,
    Target: &ModelBinding,
    Current: &[GatewayPrice],
    Changes: &[GatewayPrice],
    At: i64,
) -> Result<Vec<GatewayPrice>> {
    let mut Rates = Current.to_vec();
    let mut Keys = BTreeSet::new();
    let mut Ids = BTreeSet::new();
    for Price in Changes {
        if Price.Instance.as_ref() != Some(&Target.Instance)
            || Price.Multiplier.is_some()
            || Price.When.is_some()
            || Price.ModelPattern.is_some()
            || Price.Model.as_ref() != Some(&Target.ProviderModel)
            || Price.EffectiveFromUnixMs != 0
            || !Keys.insert(Key(Price))
            || !Ids.insert(&Price.Id)
        {
            return Err(Invalid(
                "Expected a unique target model rate starting at confirmation",
            ));
        }
        let Config = Configuration(Price.clone());
        ValidateConfiguration(&Config)?;
        if Encode(&Config)?.len() > crate::Limits::GatewayConfigurationBytes {
            return Err(Invalid("Price exceeds the configuration limit"));
        }
        let Existing = Current
            .iter()
            .find(|P| Key(P) == Key(Price) && P.Model.is_some());
        let Head: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(Revision) FROM GatewayConfigVersions WHERE Kind=? AND Id=?",
        )
        .bind(Kinds::Prices)
        .bind(&Price.Id)
        .fetch_one(&mut **Tx)
        .await
        .map_err(Database)?;
        match (Existing, Head) {
            (Some(P), Some(Revision))
                if P.Id == Price.Id
                    && Revision as u64 == P.Revision
                    && Price.Revision == P.Revision + 1
                    && Price.EffectiveUntilUnixMs == P.EffectiveUntilUnixMs => {}
            (None, None) if Price.Revision == 1 && Price.EffectiveUntilUnixMs.is_none() => {}
            _ => return Err(Conflict()),
        }
        let Scheduled: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayConfigVersions WHERE Kind=? AND json_extract(Body,'$.Value.Instance.Id')=? AND json_extract(Body,'$.Value.Model')=? AND json_extract(Body,'$.Value.Metric')=? AND json_extract(Body,'$.Value.Unit')=? AND json_extract(Body,'$.Value.Currency')=? AND json_extract(Body,'$.Value.EffectiveFromUnixMs')>?)")
            .bind(Kinds::Prices).bind(&Target.Instance.Id).bind(&Target.ProviderModel).bind(&Price.Metric).bind(&Price.Unit).bind(&Price.Currency).bind(At)
            .fetch_one(&mut **Tx).await.map_err(Database)?;
        if Scheduled {
            return Err(Conflict());
        }
        Rates.retain(|P| Key(P) != Key(Price));
        Rates.push(Price.clone());
    }
    if Rates.len() > 64 {
        return Err(Invalid("Too many frozen prices"));
    }
    for Currency in Changes
        .iter()
        .filter(|P| P.Unit == "Token")
        .map(|P| &P.Currency)
        .collect::<BTreeSet<_>>()
    {
        let Token = |Metric: &str| {
            Rates
                .iter()
                .find(|P| &P.Currency == Currency && P.Unit == "Token" && P.Metric == Metric)
        };
        let (Some(Input), Some(_)) = (Token("Input"), Token("Output")) else {
            return Err(Invalid(
                "Model rate changes require input and output prices",
            ));
        };
        for Metric in ["CacheRead", "CacheWrite", "CacheWriteHour"] {
            if Token(Metric).is_some()
                && !ArmillaryServerPorts::Gateway::ExcludedMetrics(Input)
                    .iter()
                    .any(|M| M == Metric)
            {
                return Err(Invalid(
                    "Separately priced cache tokens must be excluded from input",
                ));
            }
        }
    }
    Ok(Rates)
}

pub(super) async fn Publish(
    Tx: &mut Transaction<'_, Sqlite>,
    Changes: Vec<GatewayPrice>,
    At: u64,
) -> Result<()> {
    for mut Price in Changes {
        Price.EffectiveFromUnixMs = At;
        let Config = Configuration(Price);
        ValidateConfiguration(&Config)?;
        AppendVersion(Tx, &Config).await?;
    }
    Ok(())
}
