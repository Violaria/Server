-- An approval retains the exact immutable request sent to the manager.
CREATE TABLE SandboxDecisions (
    OperationId TEXT PRIMARY KEY NOT NULL REFERENCES SandboxOperations(Id),
    Approver TEXT NOT NULL,
    Assignment TEXT NOT NULL CHECK(json_valid(Assignment)),
    Intent TEXT NOT NULL CHECK(json_valid(Intent)),
    DecidedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE TRIGGER SandboxDecisionFrozen BEFORE UPDATE ON SandboxDecisions
BEGIN SELECT RAISE(ABORT,'Sandbox.OperationConflict'); END;
