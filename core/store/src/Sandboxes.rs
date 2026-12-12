//! A pinned observation never adopts an existing device. Only the configured
//! name goes to other principals, even if the guest later renames itself.
use super::*;

const CurrentKey: &str = "EXISTS(SELECT 1 FROM PrincipalKeys AS K WHERE K.KeyId=Devices.KeyId
    AND K.PrincipalId=Devices.PrincipalId AND K.DeviceId=Devices.Id
    AND (K.ExpiresAt IS NULL OR julianday(K.ExpiresAt)>julianday('now')))";

impl Store {
    pub async fn ObserveSandboxes(&self, Pins: &[&SandboxRegistration]) -> Result<SandboxList> {
        if Pins.is_empty() {
            return Ok(SandboxList { Items: Vec::new() });
        }
        let Rows: Vec<(i64, String)> = sqlx::query_as(&format!(
            "SELECT Pin.key, CASE
                WHEN EXISTS(SELECT 1 FROM Principals WHERE Id=Devices.PrincipalId AND Status='Disabled')
                OR (Devices.KeyId IS NOT NULL AND NOT {CurrentKey}) THEN 'Inactive'
                ELSE {} END
             FROM json_each(?) AS Pin
             JOIN Devices ON Devices.Id=json_extract(Pin.value,'$.DeviceId')
                AND Devices.PrincipalId=json_extract(Pin.value,'$.PrincipalId')
             JOIN Folders ON Folders.DeviceId=Devices.Id
                AND Folders.Id=json_extract(Pin.value,'$.FolderId')
             ORDER BY Pin.key",
            Devices::Membership
        ))
        .bind(Encode(&Pins)?)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let Items = Rows
            .into_iter()
            .map(|(Index, Membership)| {
                let Pin = Pins[Index as usize];
                let Connection = if Membership != "Active" {
                    SandboxConnection::Inactive
                } else if self.Online(&Pin.DeviceId) {
                    SandboxConnection::Online
                } else {
                    SandboxConnection::Offline
                };
                SandboxView {
                    Id: Pin.Id.clone(),
                    Name: Pin.Name.clone(),
                    PrincipalId: Pin.PrincipalId.clone(),
                    Connection,
                }
            })
            .collect();
        Ok(SandboxList { Items })
    }

    /// Enrollment needs an active device credential and its principal, even
    /// where an embedded device without a key could be observed.
    pub async fn MatchesSandboxGuest(
        &self,
        Guest: &ArmillaryServerPorts::Sandboxes::Identity,
    ) -> Result<bool> {
        self.GuestMatches(Guest, None).await
    }

    pub async fn MatchesPairedGuest(
        &self,
        Guest: &SandboxIdentity,
        HostId: &str,
        PairingId: &str,
    ) -> Result<bool> {
        self.GuestMatches(Guest, Some((HostId, PairingId))).await
    }

    async fn GuestMatches(
        &self,
        Guest: &SandboxIdentity,
        Origin: Option<(&str, &str)>,
    ) -> Result<bool> {
        sqlx::query_scalar(&format!(
            "SELECT EXISTS(SELECT 1 FROM Devices
              JOIN Folders ON Folders.DeviceId=Devices.Id
              JOIN Principals ON Principals.Id=Devices.PrincipalId
              WHERE Devices.PrincipalId=? AND Devices.Id=? AND Folders.Id=? AND Devices.KeyId=?
              AND Principals.Status='Active' AND ({})='Active'
              AND {CurrentKey}
              AND (?5 IS NULL OR (
                EXISTS(SELECT 1 FROM DevicePairingOrigins O
                 WHERE O.DeviceId=Devices.Id AND O.KeyId=Devices.KeyId AND O.HostId=?5 AND O.PairingId=?6)
                AND EXISTS(SELECT 1 FROM json_each(Principals.Access,'$.Scopes') WHERE value='Devices:Connect')
              )))",
            Devices::Membership
        ))
        .bind(&Guest.PrincipalId)
        .bind(&Guest.DeviceId)
        .bind(&Guest.FolderId)
        .bind(&Guest.KeyId)
        .bind(Origin.map(|Pair| Pair.0))
        .bind(Origin.map(|Pair| Pair.1))
        .fetch_one(&self.Pool)
        .await
        .map_err(Database)
    }
}
