CREATE TABLE sessionApprovalModes (
  sessionId TEXT PRIMARY KEY REFERENCES sessions (id),
  mode TEXT NOT NULL,
  setBy TEXT NOT NULL,
  setAt INTEGER NOT NULL
);
ALTER TABLE approvals ADD COLUMN decider TEXT;
ALTER TABLE agentApprovals ADD COLUMN decider TEXT;
ALTER TABLE workflowApprovals ADD COLUMN decider TEXT;
-- Full-access principals and keys gain the scope for unattended approval.
UPDATE principals SET access=json_set(access, '$.scopes[#]', 'approvals:auto')
WHERE EXISTS (SELECT 1 FROM json_each(access, '$.scopes') WHERE value='configuration:write')
  AND EXISTS (SELECT 1 FROM json_each(access, '$.scopes') WHERE value='approvals:write')
  AND NOT EXISTS (SELECT 1 FROM json_each(access, '$.scopes') WHERE value='approvals:auto');
UPDATE principalKeys SET access=json_set(access, '$.scopes[#]', 'approvals:auto')
WHERE EXISTS (SELECT 1 FROM json_each(access, '$.scopes') WHERE value='configuration:write')
  AND EXISTS (SELECT 1 FROM json_each(access, '$.scopes') WHERE value='approvals:write')
  AND NOT EXISTS (SELECT 1 FROM json_each(access, '$.scopes') WHERE value='approvals:auto');
