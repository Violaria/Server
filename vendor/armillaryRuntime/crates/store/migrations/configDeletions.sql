CREATE TABLE configDeletions (
  kind TEXT NOT NULL,
  id TEXT NOT NULL,
  revision INTEGER NOT NULL,
  deletedAtUnixMs INTEGER NOT NULL,
  actor TEXT,
  PRIMARY KEY(kind, id, revision)
);
-- Branches that a family publication dropped before deletions were recorded.
INSERT INTO configDeletions(kind, id, revision, deletedAtUnixMs, actor)
  SELECT 'recipes', m.id, (SELECT MAX(revision) FROM configs WHERE kind='recipes' AND id=m.id), 0, NULL
  FROM recipeMembers m
  WHERE m.active=0 AND EXISTS(SELECT 1 FROM configs WHERE kind='recipes' AND id=m.id);
