-- What a Host approves without asking, in a Workspace or one Session of it.
CREATE TABLE permissionRules (
  id TEXT PRIMARY KEY,
  workspaceId TEXT NOT NULL,
  sessionId TEXT REFERENCES sessions (id),
  rule TEXT NOT NULL,
  createdBy TEXT NOT NULL,
  createdAt INTEGER NOT NULL
);
CREATE INDEX permissionRulesByWorkspace ON permissionRules (workspaceId);
