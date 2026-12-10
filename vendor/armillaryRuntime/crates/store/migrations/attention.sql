-- Attention: what needs the person and what finished, across Sessions.
--
-- attentionDesired derives, from the durable state of every source, the item
-- each source object should have. A change of a source row marks its object
-- in attentionDirty, and one trigger, attentionReconcile, compares the object's
-- item with its desired item in the same transaction: it writes or removes the
-- item and appends an event under the next Host attention sequence. Rebuilding
-- marks every object again.

CREATE TABLE attentionCounter (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  sequence INTEGER NOT NULL
);
INSERT INTO attentionCounter(id, sequence) VALUES (1, 0);

CREATE TABLE attentionItems (
  id TEXT PRIMARY KEY,
  sourceKind TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('approval','decision','reconcile','interrupted','failed','completed')),
  reason TEXT NOT NULL,
  subject TEXT NOT NULL,
  sessionId TEXT,
  workspaceId TEXT,
  recipeId TEXT,
  recipeRevision INTEGER,
  triggerId TEXT,
  sessionSequence INTEGER,
  sequence INTEGER NOT NULL,
  createdAt TEXT NOT NULL,
  UNIQUE (sourceKind, sourceId)
);
CREATE INDEX attentionItemsBySession ON attentionItems (sessionId, kind);

-- An upserted event carries the item as it then was; a removed event names
-- the item and where it belonged, so readers filter both by grants. An event
-- with a principal concerns that principal alone.
CREATE TABLE attentionEvents (
  sequence INTEGER PRIMARY KEY,
  eventKind TEXT NOT NULL CHECK (eventKind IN ('attention.upserted','attention.removed')),
  itemId TEXT NOT NULL,
  principalId TEXT,
  itemKind TEXT,
  reason TEXT,
  subject TEXT,
  sessionId TEXT,
  workspaceId TEXT,
  recipeId TEXT,
  recipeRevision INTEGER,
  triggerId TEXT,
  sessionSequence INTEGER,
  createdAt TEXT
);

CREATE TABLE attentionSeen (
  principalId TEXT NOT NULL,
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  cursor INTEGER NOT NULL CHECK (cursor >= 0),
  PRIMARY KEY (principalId, sessionId)
);

CREATE TABLE attentionDirty (
  sourceKind TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  PRIMARY KEY (sourceKind, sourceId)
);

CREATE VIEW attentionSessions AS
SELECT id AS sessionId, state AS sessionState, workspaceId,
       json_extract(snapshot, '$.recipe.id') AS recipeId,
       json_extract(snapshot, '$.recipe.revision') AS recipeRevision
FROM sessions;

CREATE VIEW attentionDesired AS
-- Approvals of a Run that still runs.
SELECT 'approval' AS sourceKind, a.id AS sourceId, 'approval' AS kind, 'approval.pending' AS reason,
       json_object('kind', 'approval', 'sessionId', a.sessionId, 'approvalId', a.id, 'runId', a.runId) AS subject,
       a.sessionId, s.workspaceId, s.recipeId, s.recipeRevision, NULL AS triggerId
FROM approvals a JOIN attentionSessions s ON s.sessionId = a.sessionId JOIN runs r ON r.id = a.runId
WHERE a.state = 'pending' AND r.state IN ('queued','running','awaitingPermission')
UNION ALL
-- Approvals of a sub-agent execution that has not ended.
SELECT 'agentApproval', a.id, 'approval', 'agentApproval.pending',
       json_object('kind', 'approval', 'sessionId', a.sessionId, 'approvalId', a.id, 'agentId', a.agentId, 'executionId', a.executionId),
       a.sessionId, s.workspaceId, s.recipeId, s.recipeRevision, NULL
FROM agentApprovals a JOIN attentionSessions s ON s.sessionId = a.sessionId JOIN agentExecutions e ON e.id = a.executionId
WHERE a.state = 'pending' AND a.consumed = 0 AND e.state IN ('queued','running','waitingApproval','paused')
UNION ALL
-- Approvals of a workflow effect whose Run still runs.
SELECT 'workflowApproval', a.id, 'approval', 'workflowApproval.pending',
       json_object('kind', 'approval', 'sessionId', a.sessionId, 'approvalId', a.id, 'runId', a.runId, 'jobId', a.jobId),
       a.sessionId, s.workspaceId, s.recipeId, s.recipeRevision, NULL
FROM workflowApprovals a JOIN attentionSessions s ON s.sessionId = a.sessionId JOIN runs r ON r.id = a.runId
WHERE a.state = 'pending' AND a.consumed = 0 AND r.state IN ('queued','running','awaitingPermission')
UNION ALL
-- A trigger occurrence that missed its window waits for a run or skip decision.
SELECT 'triggerFire', f.id, 'decision', 'triggerFire.missed',
       CASE WHEN f.sessionId IS NULL
            THEN json_object('kind', 'triggerFire', 'triggerId', f.triggerId, 'fireId', f.id)
            ELSE json_object('kind', 'triggerFire', 'triggerId', f.triggerId, 'fireId', f.id, 'sessionId', f.sessionId) END,
       f.sessionId, json_extract(d.body, '$.workspaceId'), json_extract(d.body, '$.recipe.id'),
       json_extract(d.body, '$.recipe.revision'), f.triggerId
FROM triggerFires f JOIN triggerDefinitions d ON d.triggerId = f.triggerId AND d.revision = f.revision
WHERE f.state = 'missed'
UNION ALL
-- A missed one-shot Session cron waits for a run or skip decision.
SELECT 'sessionCron', c.id, 'decision', 'sessionCron.missed',
       json_object('kind', 'sessionCron', 'sessionId', c.sessionId, 'cronId', c.id),
       c.sessionId, s.workspaceId, s.recipeId, s.recipeRevision, NULL
FROM sessionCrons c JOIN attentionSessions s ON s.sessionId = c.sessionId
WHERE c.state = 'missed' AND c.decision IS NULL
UNION ALL
-- Model candidates of a running Run that wait for a manual choice.
SELECT 'modelSelection', m.attemptId, 'decision', 'modelSelection.pending',
       json_object('kind', 'modelSelection', 'sessionId', r.sessionId, 'attemptId', m.attemptId, 'runId', r.id),
       r.sessionId, s.workspaceId, s.recipeId, s.recipeRevision, NULL
FROM modelCandidateSelections m JOIN modelCandidateRunAnchors x ON x.attemptId = m.attemptId
JOIN runs r ON r.id = x.runId JOIN attentionSessions s ON s.sessionId = r.sessionId
WHERE json_extract(m.body, '$.policy.kind') = 'manual' AND json_extract(m.body, '$.candidateId') IS NULL
  AND r.state IN ('queued','running','awaitingPermission')
UNION ALL
-- Runs: an unknown effect, an interruption not yet retried in an open Session, or an outcome.
SELECT 'run', r.id,
       CASE r.state WHEN 'reconcileRequired' THEN 'reconcile' ELSE r.state END, 'run.' || r.state,
       json_object('kind', 'run', 'sessionId', r.sessionId, 'runId', r.id),
       r.sessionId, s.workspaceId, s.recipeId, s.recipeRevision, NULL
FROM runs r JOIN attentionSessions s ON s.sessionId = r.sessionId
WHERE r.state IN ('reconcileRequired','failed','completed')
   OR (r.state = 'interrupted' AND s.sessionState <> 'closed'
       AND NOT EXISTS (SELECT 1 FROM runs n WHERE n.sessionId = r.sessionId AND json_extract(n.request, '$.attemptOf') = r.id))
UNION ALL
SELECT 'agentExecution', e.id,
       CASE e.state WHEN 'reconcileRequired' THEN 'reconcile' ELSE e.state END, 'agentExecution.' || e.state,
       json_object('kind', 'agentExecution', 'sessionId', e.sessionId, 'agentId', e.agentId, 'executionId', e.id),
       e.sessionId, s.workspaceId, s.recipeId, s.recipeRevision, NULL
FROM agentExecutions e JOIN attentionSessions s ON s.sessionId = e.sessionId
WHERE e.state IN ('reconcileRequired','failed','completed')
   OR (e.state = 'interrupted' AND s.sessionState <> 'closed')
UNION ALL
SELECT 'job', j.id,
       CASE j.state WHEN 'reconcileRequired' THEN 'reconcile' ELSE j.state END, 'job.' || j.state,
       json_object('kind', 'job', 'sessionId', j.sessionId, 'jobId', j.id),
       j.sessionId, s.workspaceId, s.recipeId, s.recipeRevision, NULL
FROM jobs j JOIN attentionSessions s ON s.sessionId = j.sessionId
WHERE j.state IN ('reconcileRequired','failed','completed')
   OR (j.state = 'interrupted' AND s.sessionState <> 'closed');

CREATE TRIGGER attentionReconcile AFTER INSERT ON attentionDirty BEGIN
  -- The object no longer needs an item: remove it.
  UPDATE attentionCounter SET sequence = sequence + 1
  WHERE EXISTS (SELECT 1 FROM attentionItems i WHERE i.sourceKind = NEW.sourceKind AND i.sourceId = NEW.sourceId)
    AND NOT EXISTS (SELECT 1 FROM attentionDesired d WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId);
  INSERT INTO attentionEvents(sequence, eventKind, itemId, sessionId, workspaceId, recipeId, recipeRevision, triggerId)
  SELECT (SELECT sequence FROM attentionCounter), 'attention.removed', i.id, i.sessionId, i.workspaceId, i.recipeId,
         i.recipeRevision, i.triggerId
  FROM attentionItems i
  WHERE i.sourceKind = NEW.sourceKind AND i.sourceId = NEW.sourceId
    AND NOT EXISTS (SELECT 1 FROM attentionDesired d WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId);
  DELETE FROM attentionItems
  WHERE sourceKind = NEW.sourceKind AND sourceId = NEW.sourceId
    AND NOT EXISTS (SELECT 1 FROM attentionDesired d WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId);
  -- The object needs a new or different item: write it under the next sequence.
  UPDATE attentionCounter SET sequence = sequence + 1
  WHERE EXISTS (
    SELECT 1 FROM attentionDesired d
    WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId
      AND NOT EXISTS (SELECT 1 FROM attentionItems i WHERE i.sourceKind = d.sourceKind AND i.sourceId = d.sourceId
                      AND i.kind = d.kind AND i.reason = d.reason));
  INSERT INTO attentionEvents(sequence, eventKind, itemId, itemKind, reason, subject, sessionId, workspaceId, recipeId,
                              recipeRevision, triggerId, sessionSequence, createdAt)
  SELECT (SELECT sequence FROM attentionCounter), 'attention.upserted', d.sourceKind || ':' || d.sourceId, d.kind,
         d.reason, d.subject, d.sessionId, d.workspaceId, d.recipeId, d.recipeRevision, d.triggerId,
         (SELECT seq FROM sessions WHERE id = d.sessionId), strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
  FROM attentionDesired d
  WHERE d.sourceKind = NEW.sourceKind AND d.sourceId = NEW.sourceId
    AND NOT EXISTS (SELECT 1 FROM attentionItems i WHERE i.sourceKind = d.sourceKind AND i.sourceId = d.sourceId
                    AND i.kind = d.kind AND i.reason = d.reason);
  INSERT OR REPLACE INTO attentionItems(id, sourceKind, sourceId, kind, reason, subject, sessionId, workspaceId, recipeId,
                                        recipeRevision, triggerId, sessionSequence, sequence, createdAt)
  SELECT e.itemId, NEW.sourceKind, NEW.sourceId, e.itemKind, e.reason, e.subject, e.sessionId, e.workspaceId,
         e.recipeId, e.recipeRevision, e.triggerId, e.sessionSequence, e.sequence, e.createdAt
  FROM attentionEvents e
  WHERE e.sequence = (SELECT sequence FROM attentionCounter) AND e.eventKind = 'attention.upserted'
    AND e.itemId = NEW.sourceKind || ':' || NEW.sourceId;
  -- Readers older than the retained events list again.
  DELETE FROM attentionEvents WHERE sequence <= (SELECT sequence FROM attentionCounter) - 10000;
  DELETE FROM attentionDirty WHERE sourceKind = NEW.sourceKind AND sourceId = NEW.sourceId;
END;

-- Every write of a source marks the objects whose items it may change.
CREATE TRIGGER attentionRunInserted AFTER INSERT ON runs BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('run', NEW.id);
  -- A new attempt ends the interruption it retries.
  INSERT OR IGNORE INTO attentionDirty
  SELECT 'run', json_extract(NEW.request, '$.attemptOf') WHERE json_extract(NEW.request, '$.attemptOf') IS NOT NULL;
END;
CREATE TRIGGER attentionRunChanged AFTER UPDATE OF state ON runs BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('run', NEW.id);
  INSERT OR IGNORE INTO attentionDirty SELECT 'approval', id FROM approvals WHERE runId = NEW.id;
  INSERT OR IGNORE INTO attentionDirty SELECT 'workflowApproval', id FROM workflowApprovals WHERE runId = NEW.id;
  INSERT OR IGNORE INTO attentionDirty SELECT 'modelSelection', attemptId FROM modelCandidateRunAnchors WHERE runId = NEW.id;
END;
CREATE TRIGGER attentionRunDeleted AFTER DELETE ON runs BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('run', OLD.id);
END;
CREATE TRIGGER attentionApprovalWritten AFTER INSERT ON approvals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('approval', NEW.id);
END;
CREATE TRIGGER attentionApprovalChanged AFTER UPDATE OF state ON approvals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('approval', NEW.id);
END;
CREATE TRIGGER attentionApprovalDeleted AFTER DELETE ON approvals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('approval', OLD.id);
END;
CREATE TRIGGER attentionAgentApprovalWritten AFTER INSERT ON agentApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('agentApproval', NEW.id);
END;
CREATE TRIGGER attentionAgentApprovalChanged AFTER UPDATE OF state, consumed ON agentApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('agentApproval', NEW.id);
END;
CREATE TRIGGER attentionAgentApprovalDeleted AFTER DELETE ON agentApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('agentApproval', OLD.id);
END;
CREATE TRIGGER attentionWorkflowApprovalWritten AFTER INSERT ON workflowApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('workflowApproval', NEW.id);
END;
CREATE TRIGGER attentionWorkflowApprovalChanged AFTER UPDATE OF state, consumed ON workflowApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('workflowApproval', NEW.id);
END;
CREATE TRIGGER attentionWorkflowApprovalDeleted AFTER DELETE ON workflowApprovals BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('workflowApproval', OLD.id);
END;
CREATE TRIGGER attentionExecutionWritten AFTER INSERT ON agentExecutions BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('agentExecution', NEW.id);
END;
CREATE TRIGGER attentionExecutionChanged AFTER UPDATE OF state ON agentExecutions BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('agentExecution', NEW.id);
  INSERT OR IGNORE INTO attentionDirty SELECT 'agentApproval', id FROM agentApprovals WHERE executionId = NEW.id;
END;
CREATE TRIGGER attentionExecutionDeleted AFTER DELETE ON agentExecutions BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('agentExecution', OLD.id);
END;
CREATE TRIGGER attentionJobWritten AFTER INSERT ON jobs BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('job', NEW.id);
END;
CREATE TRIGGER attentionJobChanged AFTER UPDATE OF state ON jobs BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('job', NEW.id);
END;
CREATE TRIGGER attentionJobDeleted AFTER DELETE ON jobs BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('job', OLD.id);
END;
CREATE TRIGGER attentionFireWritten AFTER INSERT ON triggerFires BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('triggerFire', NEW.id);
END;
CREATE TRIGGER attentionFireChanged AFTER UPDATE OF state, sessionId ON triggerFires BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('triggerFire', NEW.id);
END;
CREATE TRIGGER attentionFireDeleted AFTER DELETE ON triggerFires BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('triggerFire', OLD.id);
END;
CREATE TRIGGER attentionCronWritten AFTER INSERT ON sessionCrons BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('sessionCron', NEW.id);
END;
CREATE TRIGGER attentionCronChanged AFTER UPDATE OF state, decision ON sessionCrons BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('sessionCron', NEW.id);
END;
CREATE TRIGGER attentionCronDeleted AFTER DELETE ON sessionCrons BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('sessionCron', OLD.id);
END;
CREATE TRIGGER attentionSelectionWritten AFTER INSERT ON modelCandidateSelections BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('modelSelection', NEW.attemptId);
END;
CREATE TRIGGER attentionSelectionChanged AFTER UPDATE OF body ON modelCandidateSelections BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('modelSelection', NEW.attemptId);
END;
CREATE TRIGGER attentionSelectionAnchored AFTER INSERT ON modelCandidateRunAnchors BEGIN
  INSERT OR IGNORE INTO attentionDirty VALUES ('modelSelection', NEW.attemptId);
END;
-- Closing a Session ends its interruptions.
CREATE TRIGGER attentionSessionChanged AFTER UPDATE OF state ON sessions BEGIN
  INSERT OR IGNORE INTO attentionDirty SELECT 'run', id FROM runs WHERE sessionId = NEW.id AND state = 'interrupted';
  INSERT OR IGNORE INTO attentionDirty
  SELECT 'agentExecution', id FROM agentExecutions WHERE sessionId = NEW.id AND state = 'interrupted';
  INSERT OR IGNORE INTO attentionDirty SELECT 'job', id FROM jobs WHERE sessionId = NEW.id AND state = 'interrupted';
END;

-- The projection of the state this step finds.
INSERT OR IGNORE INTO attentionDirty SELECT sourceKind, sourceId FROM attentionDesired;
