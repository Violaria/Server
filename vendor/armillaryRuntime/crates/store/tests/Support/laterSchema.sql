-- Earlier databases determined Job policy from the published executor kind.
ALTER TABLE Jobs DROP COLUMN ExecutionClass;
DROP VIEW executionUsageFacts;
DROP TRIGGER captureGatewayAccounting;
DROP TABLE gatewayAccountingOwners;
DROP VIEW gatewayAccountOrigins;
DROP TRIGGER releaseJobExecutionPermit;
DROP TABLE jobExecutionPermits;
DROP VIEW workflowAccountSamples;
DROP INDEX budgetRunsByAccount;
DROP TRIGGER captureGatewayPrincipal;
DROP VIEW gatewayCallPrincipals;
ALTER TABLE gatewayCalls DROP COLUMN accountingPrincipal;
DROP TABLE folders;
DROP TABLE computers;
DROP TABLE agentApprovalTurns;
DROP VIEW recoverableApprovalTurns;
DROP VIEW unresolvedToolAttempts;
DROP TABLE runApprovalTurns;
-- Recreate the historical approval tables used by these downgrade fixtures.
DROP VIEW approvals;
CREATE TABLE approvals (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  runId TEXT NOT NULL REFERENCES runs (id),
  callId TEXT NOT NULL,
  body TEXT NOT NULL,
  state TEXT NOT NULL,
  UNIQUE (runId, callId)
);
ALTER TABLE approvals ADD COLUMN decider TEXT;
ALTER TABLE approvals ADD COLUMN hook TEXT;
INSERT INTO approvals(id,sessionId,runId,callId,body,state,decider,hook) SELECT id,sessionId,runId,callId,body,state,decider,hook FROM executionApprovals WHERE ownerKind='run';
DROP VIEW agentApprovals;
CREATE TABLE agentApprovals (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  agentId TEXT NOT NULL REFERENCES agents (id),
  executionId TEXT NOT NULL REFERENCES agentExecutions (id),
  epoch INTEGER NOT NULL CHECK (epoch BETWEEN 1 AND 2147483647),
  callId TEXT NOT NULL,
  body TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','approved','denied','expired')),
  consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0, 1)),
  UNIQUE (agentId, executionId, callId, epoch)
);
ALTER TABLE agentApprovals ADD COLUMN decider TEXT;
ALTER TABLE agentApprovals ADD COLUMN hook TEXT;
INSERT INTO agentApprovals(id,sessionId,agentId,executionId,epoch,callId,body,state,consumed,decider,hook) SELECT id,sessionId,agentId,executionId,epoch,callId,body,state,consumed,decider,hook FROM executionApprovals WHERE ownerKind='agent';
DROP VIEW workflowApprovals;
CREATE TABLE workflowApprovals (
  id TEXT PRIMARY KEY,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  runId TEXT NOT NULL REFERENCES runs (id),
  jobId TEXT NOT NULL REFERENCES jobs (id),
  stepPath TEXT NOT NULL,
  attempt INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 3),
  callId TEXT NOT NULL,
  body TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','approved','denied','expired')),
  consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0, 1)),
  UNIQUE (jobId, stepPath, callId, attempt)
);
ALTER TABLE workflowApprovals ADD COLUMN decider TEXT;
ALTER TABLE workflowApprovals ADD COLUMN hook TEXT;
INSERT INTO workflowApprovals(id,sessionId,runId,jobId,stepPath,attempt,callId,body,state,consumed,decider,hook) SELECT id,sessionId,runId,jobId,stepPath,attempt,callId,body,state,consumed,decider,hook FROM executionApprovals WHERE ownerKind='workflow';
DROP TABLE executionApprovals;
DROP TABLE IF EXISTS taskMemos;
ALTER TABLE sessionInputs DROP COLUMN authority;
ALTER TABLE sessionInputs DROP COLUMN admittedAccess;
ALTER TABLE sessionCrons DROP COLUMN authority;
ALTER TABLE sessionCrons DROP COLUMN admittedAccess;
ALTER TABLE modelCalls DROP COLUMN authority;
ALTER TABLE modelCalls DROP COLUMN admittedAccess;
ALTER TABLE agentExecutions DROP COLUMN authority;
ALTER TABLE agentExecutions DROP COLUMN admittedAccess;
ALTER TABLE events DROP COLUMN actor;
ALTER TABLE jobInteractions DROP COLUMN directActor;
ALTER TABLE calls DROP COLUMN dispatchRunId;
ALTER TABLE calls DROP COLUMN outcomeUnknown;
ALTER TABLE runs DROP COLUMN actor;
ALTER TABLE runs DROP COLUMN authority;
ALTER TABLE runs DROP COLUMN admittedAccess;
ALTER TABLE sessionInputs DROP COLUMN actor;
ALTER TABLE triggerDefinitions DROP COLUMN publisher;
-- Removes what migrations 11 to 21 add, so a test can step a database back to an earlier schema.
DROP TABLE agentTeams;
ALTER TABLE sessions DROP COLUMN tags;
ALTER TABLE sessions DROP COLUMN name;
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
