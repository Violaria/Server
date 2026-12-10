CREATE TABLE remoteExecutions (
    id TEXT PRIMARY KEY,
    principalId TEXT NOT NULL,
    requestDigest TEXT NOT NULL,
    body TEXT NOT NULL
);
