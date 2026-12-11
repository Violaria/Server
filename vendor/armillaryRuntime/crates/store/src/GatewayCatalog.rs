//! Bounded current configuration discovery; never materialize the full history.
use crate::*;

impl Store {
    pub async fn GatewayCatalog(
        &self,
        Request: &GatewayCatalogQuery,
    ) -> Result<GatewayCatalogPage> {
        ValidateDocument("GatewayCatalogQuery", &json!(Request))
            .map_err(|Error| Fault::New("Gateway.Invalid", Error))?;
        if Request.Instance.is_some()
            && !["Bindings", "CapabilityBindings"].contains(&Request.Kind.as_str())
        {
            return Err(Fault::New(
                "Gateway.Invalid",
                "Instance filtering requires a model or capability binding catalog",
            ));
        }
        let Rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT c.Id,c.Body FROM Configs c
             WHERE c.Kind=? AND c.Id>? AND c.Revision=(
                 SELECT MAX(v.Revision) FROM Configs v WHERE v.Kind=c.Kind AND v.Id=c.Id)
             AND (? IS NULL OR json_extract(c.Body,'$.Instance.Id')=?)
             ORDER BY c.Id LIMIT ?",
        )
        .bind(&Request.Kind)
        .bind(AfterIdentifier(Request.AfterId.as_deref()))
        .bind(Request.Instance.as_ref().map(|Instance| &Instance.Id))
        .bind(Request.Instance.as_ref().map(|Instance| &Instance.Id))
        .bind(Request.Limit as i64 + 1)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let NextId = (Rows.len() > Request.Limit as usize)
            .then(|| Rows[Request.Limit as usize - 1].0.clone());
        let Items = Rows
            .into_iter()
            .take(Request.Limit as usize)
            .map(|(_, Body)| {
                let Value: Value = Decode(&Body)?;
                serde_json::from_value(json!({"Kind":Request.Kind,"Value":Value})).map_err(Database)
            })
            .collect::<Result<_>>()?;
        Ok(GatewayCatalogPage { Items, NextId })
    }
}
