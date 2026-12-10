//! Bounded current configuration discovery; never materialize the full history.
use crate::*;

impl Store {
    pub async fn gatewayCatalog(
        &self,
        request: &GatewayCatalogQuery,
    ) -> Result<GatewayCatalogPage> {
        ValidateDocument("GatewayCatalogQuery", &json!(request))
            .map_err(|error| Fault::new("gateway.invalid", error))?;
        if request.instance.is_some()
            && !["bindings", "capabilityBindings"].contains(&request.kind.as_str())
        {
            return Err(Fault::new(
                "gateway.invalid",
                "Instance filtering requires a model or capability binding catalog",
            ));
        }
        let instanceRevision = request
            .instance
            .as_ref()
            .map(|instance| i64::try_from(instance.revision))
            .transpose()
            .map_err(|_| {
                Fault::new("gateway.invalid", "Instance revision exceeds storage range")
            })?;
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT c.Id,c.Body FROM Configs c
             WHERE c.Kind=? AND c.Id>? AND c.Revision=(
                 SELECT MAX(v.Revision) FROM Configs v WHERE v.Kind=c.Kind AND v.Id=c.Id)
             AND (? IS NULL OR (json_extract(c.Body,'$.instance.id')=?
                                AND json_extract(c.Body,'$.instance.revision')=?))
             ORDER BY c.Id LIMIT ?",
        )
        .bind(&request.kind)
        .bind(afterIdentifier(request.afterId.as_deref()))
        .bind(request.instance.as_ref().map(|instance| &instance.id))
        .bind(request.instance.as_ref().map(|instance| &instance.id))
        .bind(instanceRevision)
        .bind(request.limit as i64 + 1)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        let nextId = (rows.len() > request.limit as usize)
            .then(|| rows[request.limit as usize - 1].0.clone());
        let items = rows
            .into_iter()
            .take(request.limit as usize)
            .map(|(_, body)| {
                let value: Value = decode(&body)?;
                serde_json::from_value(json!({"kind":request.kind,"value":value})).map_err(database)
            })
            .collect::<Result<_>>()?;
        Ok(GatewayCatalogPage { items, nextId })
    }
}
