-- A named group of the Agents of a Session; its members name it in agents.body.
CREATE TABLE agentTeams (
  sessionId TEXT NOT NULL REFERENCES sessions (id),
  name TEXT NOT NULL,
  description TEXT,
  idemKey TEXT NOT NULL,
  ended INTEGER NOT NULL DEFAULT 0 CHECK (ended IN (0, 1)),
  createdAt TEXT NOT NULL,
  PRIMARY KEY (sessionId, name)
);
