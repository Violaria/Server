use super::*;
use ArmillaryServerPorts::Native::{self, ArtifactReader};

#[async_trait]
impl ArtifactReader for Store {
    async fn Read(
        &self,
        Owner: &ArtifactOwner,
        Reference: &ArtifactRef,
        Limit: usize,
    ) -> Result<Vec<u8>> {
        if Reference.Owner != *Owner
            || !Reference
                .Size
                .parse::<usize>()
                .is_ok_and(|Size| Size <= Limit)
        {
            return Err(Fault::New(
                "Artifact.Reference",
                "Artifact reference exceeds its scope or limit",
            ));
        }
        let (Stored, Bytes) = self.ArtifactBounded(Owner, &Reference.Id, Limit).await?;
        if &Stored != Reference {
            return Err(Fault::New(
                "Artifact.Reference",
                "Artifact reference differs from its stored descriptor",
            ));
        }
        Ok(Bytes)
    }
}
pub(crate) async fn ValidateTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Message: &Message,
) -> Result<()> {
    let Owner = ArmillaryServerPorts::SessionArtifacts(Session);
    Native::ValidateMessage(&Owner, Message)?;
    let Some(Reference) = &Message.Native else {
        return Ok(());
    };
    // Native media belongs to the same Session and must already be published.
    // A signed outer envelope alone must not legitimize invented artifact descriptors.
    for Artifact in std::iter::once(&Reference.Artifact).chain(
        Message
            .Blocks
            .iter()
            .filter_map(|Block| Block.Artifact.as_ref()),
    ) {
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM Artifacts WHERE Id=? AND SessionId=?")
                .bind(&Artifact.Id)
                .bind(Session)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Body
            .as_deref()
            .map(Decode::<ArtifactRef>)
            .transpose()?
            .as_ref()
            != Some(Artifact)
            || Artifact.Owner != Owner
        {
            return Err(Fault::New(
                "Artifact.Reference",
                "Native response references an unpublished or changed artifact",
            ));
        }
    }
    Ok(())
}
impl Store {
    pub(crate) async fn ValidateNativeHistory(&self) -> Result<()> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        for Query in [
            "SELECT SessionId,Body FROM Messages WHERE json_type(Body,'$.Native') IS NOT NULL",
            "SELECT a.SessionId,m.Body FROM AgentMessages m JOIN Agents a ON a.Id=m.AgentId WHERE json_type(m.Body,'$.Native') IS NOT NULL",
            "SELECT j.SessionId,m.Body FROM WorkflowMessages m JOIN Jobs j ON j.Id=m.JobId WHERE json_type(m.Body,'$.Native') IS NOT NULL",
        ] {
            for Row in sqlx::query(Query)
                .fetch_all(&mut *Transaction)
                .await
                .map_err(Database)?
            {
                let Message: Message = Decode(Row.get("Body"))?;
                ValidateTransaction(&mut Transaction, Row.get("SessionId"), &Message).await?;
            }
        }
        Transaction.commit().await.map_err(Database)
    }
}
