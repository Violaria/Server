-- A binding is historical evidence even after stop, release or a new generation.
CREATE TABLE SandboxSessions (
    SessionId TEXT PRIMARY KEY NOT NULL REFERENCES Sessions(Id),
    SandboxId TEXT NOT NULL REFERENCES Sandboxes(Id),
    Generation INTEGER NOT NULL,
    PrincipalId TEXT NOT NULL,
    IssuerKeyId TEXT,
    DeviceId TEXT NOT NULL,
    FolderId TEXT NOT NULL,
    Identity TEXT NOT NULL CHECK(json_valid(Identity)),
    PairingId TEXT NOT NULL,
    HostId TEXT NOT NULL,
    Mode TEXT NOT NULL CHECK(Mode IN ('Resident','Exclusive')),
    LeaseId TEXT UNIQUE REFERENCES SandboxLeases(Id),
    CHECK ((Mode='Exclusive') = (LeaseId IS NOT NULL))
);
CREATE INDEX SandboxSessionHistory ON SandboxSessions(SandboxId,Generation);
-- A stopped exclusive disk is still private. Release alone never sanitizes it.
CREATE UNIQUE INDEX SandboxSingleTenant ON SandboxSessions(SandboxId,Generation) WHERE Mode='Exclusive';
CREATE TRIGGER SandboxSessionFrozen BEFORE UPDATE ON SandboxSessions
BEGIN SELECT RAISE(ABORT,'Sandbox.StaleGeneration'); END;
CREATE VIEW CurrentSandboxSessions AS
SELECT B.* FROM SandboxSessions B
JOIN Sessions S ON S.Id=B.SessionId AND S.WorkspaceId=B.FolderId
    AND coalesce(S.PrincipalId,'LocalOwner')=B.PrincipalId
JOIN Sandboxes V ON V.Id=B.SandboxId AND V.Generation=B.Generation AND V.Mode=B.Mode
    AND V.DeviceId=B.DeviceId AND V.FolderId=B.FolderId AND V.State='Ready'
    AND V.ManagerId=json_extract(B.Identity,'$.ManagerId')
    AND V.InstanceId=json_extract(B.Identity,'$.InstanceId')
    AND V.PrincipalId=json_extract(B.Identity,'$.PrincipalId')
    AND json_extract(V.Template,'$.Digest')=json_extract(B.Identity,'$.TemplateDigest')
JOIN Folders F ON F.Id=B.FolderId AND F.DeviceId=B.DeviceId AND F.Path=json_extract(S.Snapshot,'$.Folder.Path')
JOIN Devices D ON D.Id=B.DeviceId AND D.PrincipalId=V.PrincipalId
    AND D.KeyId=json_extract(B.Identity,'$.KeyId') AND D.RevokedAt IS NULL
    AND julianday(D.LeaseExpiresAt)>julianday('now')
JOIN DevicePairingOrigins O ON O.DeviceId=D.Id AND O.KeyId=D.KeyId AND O.PairingId=B.PairingId AND O.HostId=B.HostId
JOIN PrincipalKeys K ON K.KeyId=D.KeyId AND K.DeviceId=D.Id AND K.PrincipalId=V.PrincipalId
    AND K.RevokedAt IS NULL AND (K.ExpiresAt IS NULL OR julianday(K.ExpiresAt)>julianday('now'))
JOIN Principals P ON P.Id=V.PrincipalId AND P.Status='Active'
WHERE EXISTS(SELECT 1 FROM json_each(P.Access,'$.Scopes') WHERE value='Devices:Connect')
    AND NOT EXISTS(SELECT 1 FROM SandboxOperations A WHERE A.SandboxId=B.SandboxId
        AND A.State IN ('Pending','Approved','Dispatched','Unknown'))
    AND (B.Mode='Resident' OR EXISTS(SELECT 1 FROM SandboxLeases L WHERE L.Id=B.LeaseId
        AND L.SessionId=S.Id AND L.SandboxId=B.SandboxId AND L.Generation=B.Generation
        AND L.DeviceId=B.DeviceId AND L.FolderId=B.FolderId AND L.PrincipalId=B.PrincipalId
        AND L.ReleasedAt IS NULL AND L.ExpiresAtUnixSeconds>unixepoch()));
