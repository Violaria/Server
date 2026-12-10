CREATE TABLE agentCompactions (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  agentId TEXT NOT NULL REFERENCES agents (id),
  executionId TEXT NOT NULL REFERENCES agentExecutions (id),
  id TEXT NOT NULL UNIQUE,
  throughOrdinal INTEGER NOT NULL,
  body TEXT NOT NULL,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX agentCompactionsAgent ON agentCompactions (agentId, sequence);
CREATE TABLE agentCompactionAttempts (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  agentId TEXT NOT NULL REFERENCES agents (id),
  executionId TEXT NOT NULL REFERENCES agentExecutions (id),
  id TEXT NOT NULL UNIQUE,
  state TEXT NOT NULL CHECK (state IN ('started', 'failed', 'committed')),
  errorCode TEXT,
  windowTokens INTEGER,
  windowSource TEXT
);
CREATE INDEX agentCompactionAttemptsAgent ON agentCompactionAttempts (agentId, sequence);
