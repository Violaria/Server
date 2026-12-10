-- Sessions record how long they live, the Route a client chose as the
-- primary model, and the control values stated at creation.
ALTER TABLE sessions ADD COLUMN lifetime TEXT NOT NULL DEFAULT 'persistent' CHECK (lifetime IN ('persistent','run'));
ALTER TABLE sessions ADD COLUMN model TEXT;
ALTER TABLE sessions ADD COLUMN controls TEXT;
-- The principal that created a Session; absent for the embedded Host's owner.
ALTER TABLE sessions ADD COLUMN principalId TEXT;
-- The principal that last published a trigger; its Sessions belong to it.
ALTER TABLE triggers ADD COLUMN principalId TEXT;
-- A model call is a durable resource of the principal that made it. Its
-- idempotency key is scoped to that principal; a continuation names the
-- completed call it follows.
CREATE TABLE modelCalls (
  id TEXT PRIMARY KEY,
  principalId TEXT NOT NULL,
  idemKey TEXT NOT NULL,
  requestHash TEXT NOT NULL,
  model TEXT NOT NULL,
  request TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('queued','running','completed','failed','cancelled','unknown')),
  target TEXT NOT NULL,
  afterCallId TEXT REFERENCES modelCalls (id),
  output TEXT,
  reply TEXT,
  stopReason TEXT,
  usage TEXT,
  cost TEXT,
  error TEXT,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  updatedAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  UNIQUE (principalId, idemKey)
);
CREATE INDEX modelCallsByPrincipal ON modelCalls (principalId, createdAt, id);
CREATE TABLE modelCallEvents (
  callId TEXT NOT NULL REFERENCES modelCalls (id),
  sequence INTEGER NOT NULL CHECK (sequence>0),
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY (callId, sequence)
);
-- An artifact belongs to a Session or to a client's model call; exactly one
-- of the two owners is set.
CREATE TABLE artifactsOwned (
  id TEXT PRIMARY KEY,
  sessionId TEXT REFERENCES sessions (id),
  callId TEXT REFERENCES modelCalls (id),
  sha256 TEXT NOT NULL,
  size INTEGER NOT NULL,
  body TEXT NOT NULL,
  CHECK ((sessionId IS NULL) <> (callId IS NULL))
);
INSERT INTO artifactsOwned (id, sessionId, sha256, size, body)
SELECT id, sessionId, sha256, size, body FROM artifacts;
DROP TABLE artifacts;
ALTER TABLE artifactsOwned RENAME TO artifacts;
-- Principals are users or programs; a key is one credential of a principal,
-- kept as a verifier. A revoked key ID is never reused.
CREATE TABLE principals (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('active','disabled')),
  access TEXT NOT NULL,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  createdBy TEXT,
  disabledAt TEXT
);
CREATE TABLE principalKeys (
  keyId TEXT PRIMARY KEY,
  principalId TEXT NOT NULL REFERENCES principals (id),
  name TEXT NOT NULL,
  verifier TEXT NOT NULL,
  access TEXT NOT NULL,
  createdAt TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  createdBy TEXT,
  expiresAt TEXT CHECK (expiresAt IS NULL OR julianday(expiresAt) IS NOT NULL),
  revokedAt TEXT,
  lastUsedAt TEXT
);
CREATE INDEX principalKeysByPrincipal ON principalKeys (principalId, createdAt);
