CREATE TABLE sessionSettings (
  sessionId TEXT PRIMARY KEY REFERENCES sessions (id),
  revision INTEGER NOT NULL,
  body TEXT NOT NULL
);
ALTER TABLE runs ADD COLUMN settings TEXT;
