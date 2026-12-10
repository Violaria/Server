-- Computers that run the tools of Sessions in their folders.
CREATE TABLE computers (
  id TEXT PRIMARY KEY,
  principalId TEXT NOT NULL,
  name TEXT NOT NULL,
  platform TEXT NOT NULL CHECK (platform IN ('linux','macos','windows')),
  seenAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
-- A folder's ID is the workspace ID of its Sessions.
CREATE TABLE folders (
  id TEXT PRIMARY KEY,
  computerId TEXT NOT NULL REFERENCES computers (id) ON DELETE CASCADE,
  path TEXT NOT NULL,
  -- The instructions and skills the computer reported last, a FolderContext.
  context TEXT,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  UNIQUE (computerId, path)
);
