use super::*;
use ArmillaryCore::Native::{self, ArtifactReader};

#[async_trait]
impl ArtifactReader for Store {
    async fn read(
        &self,
        owner: &ArtifactOwner,
        reference: &ArtifactRef,
        limit: usize,
    ) -> Result<Vec<u8>> {
        if reference.owner != *owner
            || !reference
                .size
                .parse::<usize>()
                .is_ok_and(|size| size <= limit)
        {
            return Err(Fault::new(
                "artifact.reference",
                "Artifact reference exceeds its scope or limit",
            ));
        }
        let (stored, bytes) = self.artifactBounded(owner, &reference.id, limit).await?;
        if &stored != reference {
            return Err(Fault::new(
                "artifact.reference",
                "Artifact reference differs from its stored descriptor",
            ));
        }
        Ok(bytes)
    }
}
pub(crate) async fn validateTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    message: &Message,
) -> Result<()> {
    let owner = ArmillaryCore::sessionArtifacts(session);
    Native::validateMessage(&owner, message)?;
    let Some(reference) = &message.native else {
        return Ok(());
    };
    // Native media belongs to the same Session and must already be published.
    // A signed outer envelope alone must not legitimize invented artifact descriptors.
    for artifact in std::iter::once(&reference.artifact).chain(
        message
            .blocks
            .iter()
            .filter_map(|block| block.artifact.as_ref()),
    ) {
        let body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM Artifacts WHERE Id=? AND SessionId=?")
                .bind(&artifact.id)
                .bind(session)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if body
            .as_deref()
            .map(decode::<ArtifactRef>)
            .transpose()?
            .as_ref()
            != Some(artifact)
            || artifact.owner != owner
        {
            return Err(Fault::new(
                "artifact.reference",
                "Native response references an unpublished or changed artifact",
            ));
        }
    }
    Ok(())
}
impl Store {
    pub(crate) async fn validateNativeHistory(&self) -> Result<()> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        for query in [
            "SELECT SessionId,Body FROM Messages WHERE json_type(Body,'$.native') IS NOT NULL",
            "SELECT a.SessionId,m.Body FROM AgentMessages m JOIN Agents a ON a.Id=m.AgentId WHERE json_type(m.Body,'$.native') IS NOT NULL",
            "SELECT j.SessionId,m.Body FROM WorkflowMessages m JOIN Jobs j ON j.Id=m.JobId WHERE json_type(m.Body,'$.native') IS NOT NULL",
        ] {
            for row in sqlx::query(query)
                .fetch_all(&mut *transaction)
                .await
                .map_err(database)?
            {
                let message: Message = decode(row.get("Body"))?;
                validateTransaction(&mut transaction, row.get("SessionId"), &message).await?;
            }
        }
        transaction.commit().await.map_err(database)
    }
}
