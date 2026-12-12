BEGIN IMMEDIATE;
CREATE TEMP TABLE EmptySandboxDecisions (Empty INTEGER CHECK(Empty=1));
INSERT OR ROLLBACK INTO EmptySandboxDecisions SELECT
    (SELECT user_version FROM pragma_user_version)=56
    AND NOT EXISTS(SELECT 1 FROM SandboxDecisions)
    AND NOT EXISTS(SELECT 1 FROM SandboxOperations);
DROP TABLE EmptySandboxDecisions;
DROP TABLE SandboxDecisions;
PRAGMA user_version=55;
COMMIT;
