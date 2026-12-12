-- Outstanding authorizations only. Never store the bearer or allow an old
-- authorization to revive after a change of authority or device credential.
CREATE TABLE DevicePairings (
    PairingId TEXT PRIMARY KEY NOT NULL,
    HostId TEXT NOT NULL,
    PrincipalId TEXT NOT NULL REFERENCES Principals(Id) ON DELETE CASCADE,
    Issuer TEXT NOT NULL REFERENCES PrincipalKeys(KeyId) ON DELETE CASCADE,
    Verifier TEXT NOT NULL,
    Rejoin TEXT REFERENCES Devices(Id) ON DELETE CASCADE,
    ExpiresAt TEXT NOT NULL
);
CREATE INDEX PairingsByPrincipal ON DevicePairings(PrincipalId);
CREATE INDEX PairingsByIssuer ON DevicePairings(Issuer);
CREATE INDEX PairingsByDevice ON DevicePairings(Rejoin);
CREATE INDEX PairingsByExpiry ON DevicePairings(ExpiresAt);

CREATE TRIGGER InvalidatePrincipalPairings AFTER UPDATE OF Status,Access ON Principals
WHEN NEW.Status <> 'Active' OR NOT EXISTS (
    SELECT 1 FROM json_each(NEW.Access,'$.Scopes') WHERE value='Devices:Join'
)
BEGIN
    DELETE FROM DevicePairings WHERE PrincipalId=OLD.Id;
END;

CREATE TRIGGER InvalidateKeyPairings AFTER UPDATE OF RevokedAt,Access ON PrincipalKeys
WHEN NEW.RevokedAt IS NOT NULL OR NEW.Access <> OLD.Access
BEGIN
    DELETE FROM DevicePairings WHERE Issuer=OLD.KeyId;
    DELETE FROM DevicePairings WHERE Rejoin=OLD.DeviceId;
END;

CREATE TRIGGER InvalidateDevicePairings AFTER UPDATE OF KeyId,RevokedAt ON Devices
BEGIN
    DELETE FROM DevicePairings WHERE Rejoin=OLD.Id;
END;
