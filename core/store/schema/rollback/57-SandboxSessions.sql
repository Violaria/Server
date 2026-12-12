BEGIN IMMEDIATE;
CREATE TEMP TABLE EmptySandboxSessions (Empty INTEGER CHECK(Empty=1));
INSERT OR ROLLBACK INTO EmptySandboxSessions SELECT
    (SELECT user_version FROM pragma_user_version)=57
    AND NOT EXISTS(SELECT 1 FROM SandboxSessions)
    AND NOT EXISTS(SELECT 1 FROM SandboxLeases);
DROP TABLE EmptySandboxSessions;
DROP VIEW CurrentSandboxSessions;
DROP TABLE SandboxSessions;
PRAGMA user_version=56;
COMMIT;
