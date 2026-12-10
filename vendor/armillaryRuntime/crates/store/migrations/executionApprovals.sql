CREATE TABLE executionApprovals (
  id TEXT PRIMARY KEY,
  ownerKind TEXT NOT NULL CHECK (ownerKind IN ('run','agent','workflow')),
  sessionId TEXT NOT NULL REFERENCES sessions(id),
  runId TEXT REFERENCES runs(id),
  agentId TEXT REFERENCES agents(id),
  executionId TEXT REFERENCES agentExecutions(id),
  epoch INTEGER CHECK (epoch BETWEEN 1 AND 2147483647),
  jobId TEXT REFERENCES jobs(id),
  stepPath TEXT,
  attempt INTEGER CHECK (attempt BETWEEN 1 AND 3),
  callId TEXT NOT NULL,
  body TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','approved','denied','expired')),
  consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0,1)),
  decider TEXT,
  hook TEXT,
  attentionKind TEXT GENERATED ALWAYS AS (
    CASE ownerKind WHEN 'run' THEN 'approval' WHEN 'agent' THEN 'agentApproval' WHEN 'workflow' THEN 'workflowApproval' END
  ) VIRTUAL,
  CHECK ((runId IS NOT NULL) = (ownerKind IN ('run','workflow'))),
  CHECK ((agentId IS NOT NULL) = (ownerKind='agent') AND (executionId IS NOT NULL) = (ownerKind='agent') AND (epoch IS NOT NULL) = (ownerKind='agent')),
  CHECK ((jobId IS NOT NULL) = (ownerKind='workflow') AND (stepPath IS NOT NULL) = (ownerKind='workflow') AND (attempt IS NOT NULL) = (ownerKind='workflow'))
);
CREATE UNIQUE INDEX runApprovalCall ON executionApprovals(runId,callId) WHERE ownerKind='run';
CREATE UNIQUE INDEX agentApprovalCall ON executionApprovals(agentId,executionId,callId,epoch) WHERE ownerKind='agent';
CREATE UNIQUE INDEX workflowApprovalCall ON executionApprovals(jobId,stepPath,callId,attempt) WHERE ownerKind='workflow';
CREATE INDEX sessionApprovalState ON executionApprovals(sessionId,state);

INSERT INTO executionApprovals(ownerKind,id,sessionId,runId,callId,body,state,decider,hook)
SELECT 'run',id,sessionId,runId,callId,body,state,decider,hook FROM approvals;
INSERT INTO executionApprovals(ownerKind,id,sessionId,agentId,executionId,epoch,callId,body,state,consumed,decider,hook)
SELECT 'agent',id,sessionId,agentId,executionId,epoch,callId,body,state,consumed,decider,hook FROM agentApprovals;
INSERT INTO executionApprovals(ownerKind,id,sessionId,runId,jobId,stepPath,attempt,callId,body,state,consumed,decider,hook)
SELECT 'workflow',id,sessionId,runId,jobId,stepPath,attempt,callId,body,state,consumed,decider,hook FROM workflowApprovals;

DROP TABLE approvals;
CREATE VIEW approvals AS SELECT id,sessionId,runId,callId,body,state,decider,hook FROM executionApprovals WHERE ownerKind='run';
DROP TABLE agentApprovals;
CREATE VIEW agentApprovals AS SELECT id,sessionId,agentId,executionId,epoch,callId,body,state,consumed,decider,hook FROM executionApprovals WHERE ownerKind='agent';
DROP TABLE workflowApprovals;
CREATE VIEW workflowApprovals AS SELECT id,sessionId,runId,jobId,stepPath,attempt,callId,body,state,consumed,decider,hook FROM executionApprovals WHERE ownerKind='workflow';

CREATE TRIGGER attentionApprovalWritten AFTER INSERT ON executionApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES (NEW.attentionKind, NEW.id);
END;
CREATE TRIGGER attentionApprovalChanged AFTER UPDATE OF state,consumed ON executionApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES (NEW.attentionKind, NEW.id);
END;
CREATE TRIGGER attentionApprovalDeleted AFTER DELETE ON executionApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES (OLD.attentionKind, OLD.id);
END;
