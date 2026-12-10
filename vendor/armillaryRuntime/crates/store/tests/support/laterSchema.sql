-- Removes what migrations 11 to 19 add, so a test can step a database back to an earlier schema.
DROP VIEW memoryGenerationChunks;
DROP TABLE memoryIndexChunks;
DROP INDEX memoryGenerationsLineage;
ALTER TABLE memoryGenerations DROP COLUMN lineage;
CREATE TABLE memoryGenerationChunks (
  generationId TEXT NOT NULL REFERENCES memoryGenerations (id),
  id TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  body TEXT NOT NULL,
  rowDigest TEXT,
  written INTEGER NOT NULL DEFAULT 0 CHECK (written IN (0, 1)),
  PRIMARY KEY (generationId, id),
  FOREIGN KEY (generationId, sourceId) REFERENCES memoryGenerationSources (generationId, sourceId)
);
ALTER TABLE sessions DROP COLUMN anonymous;
DROP TABLE permissionRules;
ALTER TABLE workflowApprovals DROP COLUMN hook;
ALTER TABLE agentApprovals DROP COLUMN hook;
ALTER TABLE approvals DROP COLUMN hook;
ALTER TABLE workflowApprovals DROP COLUMN decider;
ALTER TABLE agentApprovals DROP COLUMN decider;
ALTER TABLE approvals DROP COLUMN decider;
DROP TABLE sessionApprovalModes;
ALTER TABLE runs DROP COLUMN settings;
DROP TABLE sessionSettings;
DROP TABLE agentCompactionAttempts;
DROP TABLE agentCompactions;
DROP TABLE configDeletions;
DROP TABLE recipeLegacyBranches;
DROP TABLE recipeMembers;
