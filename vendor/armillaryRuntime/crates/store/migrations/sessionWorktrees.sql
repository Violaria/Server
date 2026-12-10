-- Git worktrees that Sessions use as their directory.
CREATE TABLE worktrees (
  id TEXT PRIMARY KEY,
  workspaceId TEXT NOT NULL,
  name TEXT NOT NULL,
  path TEXT NOT NULL,
  branch TEXT NOT NULL,
  baseCommit TEXT NOT NULL,
  -- The base repository's git directory, as it was at creation.
  gitDir TEXT NOT NULL,
  gitDevice INTEGER NOT NULL,
  gitInode INTEGER NOT NULL,
  -- The worktree's administrative directory inside gitDir, once added.
  adminDir TEXT,
  -- The worktree directory's identity, once added.
  device INTEGER,
  inode INTEGER,
  state TEXT NOT NULL CHECK (state IN ('creating','ready','removing','removed','failed')),
  error TEXT,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  CHECK (state IN ('creating','failed','removed') OR (adminDir IS NOT NULL AND device IS NOT NULL AND inode IS NOT NULL))
);
-- A name names one live worktree of a workspace; removed and failed names are free again.
CREATE UNIQUE INDEX worktreeLiveName ON worktrees (workspaceId, name) WHERE state IN ('creating','ready','removing');
ALTER TABLE sessions ADD COLUMN worktreeId TEXT REFERENCES worktrees (id);
-- One open Session holds a worktree.
CREATE UNIQUE INDEX worktreeHolder ON sessions (worktreeId) WHERE worktreeId IS NOT NULL AND state <> 'closed';
