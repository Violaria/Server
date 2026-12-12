-- Offline only. Execute on one connection, stopping at the first error.
BEGIN IMMEDIATE;
CREATE TEMP TABLE EmptySandboxLedger (Empty INTEGER CHECK (Empty=1));
INSERT OR ROLLBACK INTO EmptySandboxLedger SELECT
    (SELECT user_version FROM pragma_user_version)=55
    AND NOT EXISTS(SELECT 1 FROM DevicePairingOrigins)
    AND NOT EXISTS(SELECT 1 FROM Sandboxes)
    AND NOT EXISTS(SELECT 1 FROM SandboxGrants)
    AND NOT EXISTS(SELECT 1 FROM SandboxOperations)
    AND NOT EXISTS(SELECT 1 FROM SandboxLeases)
    AND NOT EXISTS(SELECT 1 FROM SandboxAudit);
DROP TABLE EmptySandboxLedger;
DROP TRIGGER ForgetDeviceOrigin;
DROP TRIGGER ForgetKeyOrigin;
DROP TABLE DevicePairingOrigins;
DROP TABLE SandboxLeases;
DROP TABLE SandboxAudit;
DROP TABLE SandboxOperations;
DROP TABLE SandboxGrants;
DROP TABLE Sandboxes;
PRAGMA user_version=54;
COMMIT;
