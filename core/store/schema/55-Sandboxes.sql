-- Observation pins are configuration only. No Devices or Sessions are imported.
CREATE TABLE Sandboxes (
    Id TEXT PRIMARY KEY NOT NULL,
    Generation INTEGER NOT NULL CHECK (Generation BETWEEN 1 AND 9007199254740991),
    PrincipalId TEXT NOT NULL,
    ManagerId TEXT NOT NULL,
    InstanceId TEXT NOT NULL,
    Template TEXT NOT NULL CHECK (json_valid(Template)),
    Mode TEXT NOT NULL CHECK (Mode IN ('Resident','Exclusive')),
    State TEXT NOT NULL CHECK (State IN ('Reserved','Starting','Ready','Draining','Stopped','Reconciling','Destroyed')),
    DeviceId TEXT UNIQUE,
    FolderId TEXT UNIQUE,
    CHECK ((DeviceId IS NULL) = (FolderId IS NULL)),
    CHECK (State <> 'Ready' OR DeviceId IS NOT NULL),
    UNIQUE (ManagerId, InstanceId)
);
CREATE TABLE SandboxGrants (
    SandboxId TEXT NOT NULL REFERENCES Sandboxes(Id),
    PrincipalId TEXT NOT NULL,
    Ability TEXT NOT NULL CHECK (Ability IN ('Observe','Manage','Use')),
    PRIMARY KEY (SandboxId, PrincipalId, Ability)
);
CREATE TABLE SandboxOperations (
    Id TEXT PRIMARY KEY NOT NULL,
    SandboxId TEXT NOT NULL REFERENCES Sandboxes(Id),
    ExpectedGeneration INTEGER NOT NULL,
    PrincipalId TEXT NOT NULL,
    Action TEXT NOT NULL CHECK (Action IN ('Create','Start','Stop','Reset','Destroy')),
    ParametersDigest TEXT NOT NULL CHECK (length(ParametersDigest)=64 AND ParametersDigest NOT GLOB '*[^0-9a-f]*'),
    State TEXT NOT NULL CHECK (State IN ('Pending','Approved','Dispatched','Unknown','Succeeded','Failed','Expired')),
    ApprovalId TEXT UNIQUE,
    Receipt TEXT,
    CHECK (State IN ('Pending','Failed','Expired') OR ApprovalId IS NOT NULL),
    CHECK (State <> 'Succeeded' OR Receipt IS NOT NULL)
);
CREATE UNIQUE INDEX SandboxPending ON SandboxOperations(SandboxId)
    WHERE State IN ('Pending','Approved','Dispatched','Unknown');
CREATE TABLE SandboxAudit (
    Seq INTEGER PRIMARY KEY,
    OperationId TEXT NOT NULL REFERENCES SandboxOperations(Id),
    SandboxId TEXT NOT NULL,
    Generation INTEGER NOT NULL,
    PrincipalId TEXT NOT NULL,
    Action TEXT NOT NULL,
    ApprovalId TEXT,
    State TEXT NOT NULL,
    Receipt TEXT,
    RecordedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE TRIGGER SandboxIntent BEFORE INSERT ON SandboxOperations
WHEN NEW.State <> 'Pending' OR NEW.ApprovalId IS NOT NULL OR NEW.Receipt IS NOT NULL OR NEW.ExpectedGeneration IS NOT (SELECT Generation FROM Sandboxes WHERE Id=NEW.SandboxId)
BEGIN SELECT RAISE(ABORT,'Sandbox.StaleGeneration'); END;
CREATE TRIGGER SandboxRecordIntent AFTER INSERT ON SandboxOperations
BEGIN
    INSERT INTO SandboxAudit(OperationId,SandboxId,Generation,PrincipalId,Action,ApprovalId,State,Receipt)
    VALUES(NEW.Id,NEW.SandboxId,NEW.ExpectedGeneration,NEW.PrincipalId,NEW.Action,NEW.ApprovalId,NEW.State,NEW.Receipt);
END;
CREATE TRIGGER SandboxRecordResult AFTER UPDATE OF State ON SandboxOperations
WHEN NEW.State <> OLD.State
BEGIN
    INSERT INTO SandboxAudit(OperationId,SandboxId,Generation,PrincipalId,Action,ApprovalId,State,Receipt)
    VALUES(NEW.Id,NEW.SandboxId,NEW.ExpectedGeneration,NEW.PrincipalId,NEW.Action,NEW.ApprovalId,NEW.State,NEW.Receipt);
END;
CREATE TABLE SandboxLeases (
    Id TEXT PRIMARY KEY NOT NULL,
    SandboxId TEXT NOT NULL REFERENCES Sandboxes(Id),
    Generation INTEGER NOT NULL,
    PrincipalId TEXT NOT NULL,
    SessionId TEXT NOT NULL REFERENCES Sessions(Id),
    DeviceId TEXT NOT NULL,
    FolderId TEXT NOT NULL,
    ExpiresAtUnixSeconds INTEGER NOT NULL,
    ReleasedAt TEXT
);
CREATE UNIQUE INDEX SandboxOccupant ON SandboxLeases(SandboxId) WHERE ReleasedAt IS NULL;
CREATE UNIQUE INDEX SandboxBinding ON SandboxLeases(SessionId) WHERE ReleasedAt IS NULL;
CREATE TRIGGER SandboxLeaseAdmission BEFORE INSERT ON SandboxLeases
WHEN NEW.ReleasedAt IS NOT NULL OR NEW.ExpiresAtUnixSeconds <= unixepoch() OR NOT EXISTS (
    SELECT 1 FROM Sandboxes WHERE Id=NEW.SandboxId AND Generation=NEW.Generation
    AND Mode='Exclusive' AND State='Ready' AND DeviceId=NEW.DeviceId AND FolderId=NEW.FolderId
)
BEGIN SELECT RAISE(ABORT,'Sandbox.Busy'); END;
CREATE TRIGGER SandboxGeneration BEFORE UPDATE OF Generation ON Sandboxes
WHEN NEW.Generation <> OLD.Generation+1 OR EXISTS (
    SELECT 1 FROM SandboxLeases WHERE SandboxId=OLD.Id AND ReleasedAt IS NULL
) OR EXISTS (
    SELECT 1 FROM SandboxOperations WHERE SandboxId=OLD.Id AND State IN ('Dispatched','Unknown')
)
BEGIN SELECT RAISE(ABORT,'Sandbox.StaleGeneration'); END;
CREATE TRIGGER SandboxOperationTransition BEFORE UPDATE ON SandboxOperations
WHEN OLD.Id<>NEW.Id OR OLD.SandboxId<>NEW.SandboxId OR OLD.ExpectedGeneration<>NEW.ExpectedGeneration
    OR OLD.Action<>NEW.Action OR OLD.PrincipalId<>NEW.PrincipalId OR OLD.ParametersDigest<>NEW.ParametersDigest
    OR (OLD.ApprovalId IS NOT NULL AND NEW.ApprovalId IS NOT OLD.ApprovalId)
    OR NOT (
        (OLD.State='Pending' AND NEW.State IN ('Approved','Failed','Expired'))
        OR (OLD.State='Approved' AND NEW.State IN ('Dispatched','Failed','Expired'))
        OR (OLD.State='Dispatched' AND NEW.State IN ('Succeeded','Failed','Unknown'))
        OR (OLD.State='Unknown' AND NEW.State IN ('Succeeded','Failed'))
    )
    OR (NEW.State IN ('Approved','Dispatched') AND NEW.ExpectedGeneration IS NOT
        (SELECT Generation FROM Sandboxes WHERE Id=NEW.SandboxId))
BEGIN SELECT RAISE(ABORT,'Sandbox.OperationConflict'); END;
CREATE TRIGGER SandboxExpire AFTER UPDATE OF Generation ON Sandboxes
BEGIN
    UPDATE SandboxOperations SET State='Expired' WHERE SandboxId=NEW.Id AND State IN ('Pending','Approved');
END;

-- Evidence of the current dedicated enrollment only. This does not grant
-- sandbox access. No bearer, verifier or reusable credential is retained.
CREATE TABLE DevicePairingOrigins (
    DeviceId TEXT PRIMARY KEY NOT NULL REFERENCES Devices(Id) ON DELETE CASCADE,
    KeyId TEXT NOT NULL UNIQUE REFERENCES PrincipalKeys(KeyId) ON DELETE CASCADE,
    HostId TEXT NOT NULL,
    PairingId TEXT NOT NULL UNIQUE
);
CREATE TRIGGER ForgetDeviceOrigin AFTER UPDATE OF KeyId,RevokedAt ON Devices
WHEN NEW.KeyId IS NOT OLD.KeyId OR NEW.RevokedAt IS NOT NULL
BEGIN DELETE FROM DevicePairingOrigins WHERE DeviceId=OLD.Id; END;
CREATE TRIGGER ForgetKeyOrigin AFTER UPDATE OF RevokedAt,Access ON PrincipalKeys
WHEN NEW.RevokedAt IS NOT NULL OR NEW.Access <> OLD.Access
BEGIN DELETE FROM DevicePairingOrigins WHERE KeyId=OLD.KeyId; END;
