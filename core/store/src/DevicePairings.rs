//! Outstanding grants. Consumption and the complete registration share a transaction.
use super::*;
use ArmillaryServerPorts::Principals::{InvalidPairing, PairingProof};

pub struct DevicePairingGrant<'a> {
    pub Id: &'a str,
    pub Verifier: &'a str,
    pub HostId: &'a str,
    pub Issuer: &'a str,
    pub Principal: &'a str,
    pub Target: &'a DevicePairingIssue,
    pub Seconds: u64,
}

async fn Authorize(Connection: &mut SqliteConnection, Principal: &str, Issuer: &str) -> Result<()> {
    let Allowed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM PrincipalKeys k JOIN Principals p ON p.Id=k.PrincipalId
         WHERE p.Id=? AND k.KeyId=? AND p.Status='Active' AND k.DeviceId IS NULL AND k.RevokedAt IS NULL
         AND (k.ExpiresAt IS NULL OR julianday(k.ExpiresAt)>julianday('now'))
         AND EXISTS (SELECT 1 FROM json_each(k.Access,'$.Scopes') WHERE value='Devices:Join')
         AND EXISTS (SELECT 1 FROM json_each(p.Access,'$.Scopes') WHERE value='Devices:Join'))",
    )
    .bind(Principal)
    .bind(Issuer)
    .fetch_one(Connection)
    .await
    .map_err(Database)?;
    if Allowed {
        Ok(())
    } else {
        Err(InvalidPairing())
    }
}

async fn CheckTarget(
    Connection: &mut SqliteConnection,
    Principal: &str,
    Rejoin: Option<&str>,
) -> Result<()> {
    if let Some(Id) = Rejoin {
        let Owned: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM Devices WHERE Id=? AND PrincipalId=?)",
        )
        .bind(Id)
        .bind(Principal)
        .fetch_one(Connection)
        .await
        .map_err(Database)?;
        if !Owned {
            return Err(InvalidPairing());
        }
    }
    Ok(())
}

impl Store {
    pub async fn IssueDevicePairing(&self, Grant: DevicePairingGrant<'_>) -> Result<String> {
        ValidateDocument("DevicePairingIssue", &json!(Grant.Target))
            .map_err(|_| InvalidPairing())?;
        if !(1..=900).contains(&Grant.Seconds) {
            return Err(InvalidPairing());
        }
        let _Lock = self.Write.Lock().await;
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        Authorize(&mut Tx, Grant.Principal, Grant.Issuer).await?;
        CheckTarget(&mut Tx, Grant.Principal, Grant.Target.Rejoin.as_deref()).await?;
        sqlx::query(
            "DELETE FROM DevicePairings WHERE ExpiresAt<=strftime('%Y-%m-%dT%H:%M:%fZ','now')",
        )
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
        // A grant already outstanding when a lease ends cannot revive it.
        // Operators may explicitly authorize recovery after expiry.
        let ExpiresAt = sqlx::query_scalar(
            "INSERT INTO DevicePairings(PairingId,Verifier,HostId,PrincipalId,Issuer,Rejoin,ExpiresAt)
             VALUES(?1,?2,?3,?4,?5,?6,strftime('%Y-%m-%dT%H:%M:%fZ',
               min(julianday('now',?7),coalesce(
                 (SELECT julianday(LeaseExpiresAt) FROM Devices WHERE Id=?6
                  AND julianday(LeaseExpiresAt)>julianday('now')),
                 julianday('now',?7))))) RETURNING ExpiresAt",
        )
        .bind(Grant.Id)
        .bind(Grant.Verifier)
        .bind(Grant.HostId)
        .bind(Grant.Principal)
        .bind(Grant.Issuer)
        .bind(&Grant.Target.Rejoin)
        .bind(format!("+{} seconds", Grant.Seconds))
        .fetch_one(&mut *Tx)
        .await
        .map_err(Database)?;
        Tx.commit().await.map_err(Database)?;
        Ok(ExpiresAt)
    }

    pub async fn RevokeDevicePairing(
        &self,
        HostId: &str,
        Principal: &str,
        Issuer: &str,
        Id: &str,
    ) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        Authorize(&mut Tx, Principal, Issuer).await?;
        let Changed = sqlx::query(
            "DELETE FROM DevicePairings WHERE HostId=? AND PrincipalId=? AND PairingId=?",
        )
        .bind(HostId)
        .bind(Principal)
        .bind(Id)
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
        if Changed.rows_affected() != 1 {
            return Err(InvalidPairing());
        }
        Tx.commit().await.map_err(Database)
    }

    /// Returns the principal and device selected by the grant. Neither can
    /// be chosen by the unauthenticated node.
    pub async fn RedeemDevicePairing(
        &self,
        HostId: &str,
        Proof: PairingProof<'_>,
        Join: &DeviceJoin,
        Credential: DeviceCredential<'_>,
        LeaseDays: u32,
    ) -> Result<(String, String)> {
        self.RegisterPairedDevice(HostId, Proof, Join, Credential, LeaseDays, None)
            .await
    }

    pub async fn RegisterPairedDevice(
        &self,
        HostId: &str,
        Proof: PairingProof<'_>,
        Join: &DeviceJoin,
        Credential: DeviceCredential<'_>,
        LeaseDays: u32,
        Boot: Option<&ArmillaryServerPorts::Sandboxes::Boot>,
    ) -> Result<(String, String)> {
        let Proof = match Boot {
            Some(Boot) => Proof.ForBoot(Boot),
            None => Proof,
        };
        let _Lock = self.Write.Lock().await;
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let Row = sqlx::query(
            "DELETE FROM DevicePairings WHERE PairingId=? AND HostId=?
            AND julianday(ExpiresAt)>julianday('now') RETURNING PrincipalId,Issuer,Verifier,Rejoin",
        )
        .bind(Proof.Id)
        .bind(HostId)
        .fetch_optional(&mut *Tx)
        .await
        .map_err(Database)?
        .ok_or_else(InvalidPairing)?;
        if !Proof.Matches(Row.get("Verifier")) {
            return Err(InvalidPairing());
        }
        let Principal: String = Row.get("PrincipalId");
        let Rejoin: Option<String> = Row.get("Rejoin");
        let Purpose = if Rejoin.is_some() {
            DevicePairingPurpose::Rejoin
        } else {
            DevicePairingPurpose::New
        };
        if !(DevicePairingIssue { Purpose, Rejoin }).Allows(Join) {
            return Err(InvalidPairing());
        }
        Authorize(&mut Tx, &Principal, Row.get("Issuer")).await?;
        CheckTarget(&mut Tx, &Principal, Join.Rejoin.as_deref()).await?;
        let Reserved = if let Some(Boot) = Boot {
            let Target = Boot.Identity();
            if Target.PrincipalId != Principal
                || Target.KeyId != Credential.KeyId
                || Join
                    .Rejoin
                    .as_ref()
                    .is_some_and(|Id| Id != &Target.DeviceId)
                || uuid::Uuid::parse_str(&Target.DeviceId).is_err()
            {
                return Err(InvalidPairing());
            }
            Some(Target.DeviceId.as_str())
        } else {
            None
        };
        let Key = Credential.KeyId;
        let Id = Self::RegisterDevice(
            &mut Tx,
            &Principal,
            Join,
            Some(Credential),
            LeaseDays,
            Reserved,
        )
        .await?;
        sqlx::query(
            "INSERT INTO DevicePairingOrigins(DeviceId,KeyId,HostId,PairingId) VALUES(?,?,?,?)",
        )
        .bind(&Id)
        .bind(Key)
        .bind(HostId)
        .bind(Proof.Id)
        .execute(&mut *Tx)
        .await
        .map_err(Database)?;
        Tx.commit().await.map_err(Database)?;
        Ok((Principal, Id))
    }
}
