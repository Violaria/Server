ALTER TABLE runs ADD COLUMN actor TEXT;
ALTER TABLE runs ADD COLUMN authority TEXT;
ALTER TABLE runs ADD COLUMN admittedAccess TEXT;
ALTER TABLE sessionInputs ADD COLUMN actor TEXT;
ALTER TABLE calls ADD COLUMN dispatchRunId TEXT;
ALTER TABLE calls ADD COLUMN outcomeUnknown INTEGER NOT NULL DEFAULT 0 CHECK(outcomeUnknown IN (0,1));
UPDATE calls SET outcomeUnknown=1 WHERE (runId,callId) IN
  (SELECT runId,callId FROM events WHERE kind='extension.reconciliation' AND json_extract(payload,'$.outcome')='unknown');
UPDATE calls SET dispatchRunId = runId
WHERE (runId,callId) IN (SELECT runId,callId FROM events WHERE kind='tool.intent');
ALTER TABLE events ADD COLUMN actor TEXT;
ALTER TABLE jobInteractions ADD COLUMN directActor TEXT;
CREATE TABLE workflowWaitsWithApproval (
  jobId TEXT NOT NULL REFERENCES jobs (id),
  stepPath TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('timer','signal','retry','approval')),
  state TEXT NOT NULL CHECK (state IN ('waiting','ready','completed','cancelled','expired')),
  config TEXT NOT NULL,
  input TEXT NOT NULL,
  createdMs INTEGER NOT NULL,
  deadlineMs INTEGER NOT NULL,
  wakeMs INTEGER,
  signal TEXT,
  idempotencyKey TEXT,
  payload TEXT,
  PRIMARY KEY (jobId, stepPath)
);
INSERT INTO workflowWaitsWithApproval SELECT * FROM workflowWaits;
DROP TABLE workflowWaits;
ALTER TABLE workflowWaitsWithApproval RENAME TO workflowWaits;
CREATE INDEX workflowWaitDeadlines ON workflowWaits (state, deadlineMs, wakeMs);
