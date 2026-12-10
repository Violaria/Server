CREATE TABLE workflowBudgets (
  jobId TEXT PRIMARY KEY REFERENCES jobs(id),
  maxTurns INTEGER NOT NULL CHECK(maxTurns > 0),
  maxOutputTokens INTEGER NOT NULL CHECK(maxOutputTokens > 0)
);
CREATE TABLE workflowIterations (
  jobId TEXT NOT NULL REFERENCES jobs(id),
  loopPath TEXT NOT NULL,
  iteration INTEGER NOT NULL CHECK(iteration >= 0),
  state TEXT NOT NULL CHECK(state IN ('running', 'completed')),
  input TEXT NOT NULL,
  inputDigest TEXT NOT NULL,
  output TEXT,
  stateDigest TEXT,
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY(jobId, loopPath, iteration)
);
ALTER TABLE workflowSteps ADD COLUMN retry TEXT;

CREATE TABLE workflowWaitsOrchestration (
  jobId TEXT NOT NULL REFERENCES jobs (id),
  stepPath TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('timer','signal','retry')),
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
INSERT INTO workflowWaitsOrchestration SELECT * FROM workflowWaits;
DROP TABLE workflowWaits;
ALTER TABLE workflowWaitsOrchestration RENAME TO workflowWaits;
CREATE INDEX workflowWaitDeadlines ON workflowWaits (state, deadlineMs, wakeMs);
