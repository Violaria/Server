-- Generations that follow one another share their prepared chunks and their
-- index table: a lineage, named by the generation that began it. Indexes are
-- derived from the archived originals, so the ones built before are dropped
-- and the Host builds them again.
DELETE FROM memoryQueryCheckpoints;
DELETE FROM memoryQueries;
DELETE FROM memoryIndexRetirements;
DROP TABLE memoryGenerationChunks;
DELETE FROM memoryGenerationSources;
DELETE FROM memoryIndexSpaces;
DELETE FROM memoryGenerations;
ALTER TABLE memoryGenerations ADD COLUMN lineage TEXT NOT NULL DEFAULT '';
CREATE INDEX memoryGenerationsLineage ON memoryGenerations (lineage);
CREATE TABLE memoryIndexChunks (
  lineage TEXT NOT NULL REFERENCES memoryGenerations (id),
  id TEXT NOT NULL,
  sourceId TEXT NOT NULL,
  source TEXT NOT NULL,
  body TEXT NOT NULL,
  bytes INTEGER NOT NULL,
  rowDigest TEXT,
  written INTEGER NOT NULL DEFAULT 0 CHECK (written IN (0, 1)),
  PRIMARY KEY (lineage, id)
);
CREATE INDEX memoryIndexChunksSource ON memoryIndexChunks (lineage, source, rowDigest, bytes);
CREATE INDEX memoryIndexChunksId ON memoryIndexChunks (id);
CREATE VIEW memoryGenerationChunks AS
  SELECT s.generationId, c.lineage, c.id, c.sourceId, c.body, c.bytes, c.rowDigest, c.written
  FROM memoryGenerationSources s
  JOIN memoryGenerations g ON g.id = s.generationId
  JOIN memoryIndexChunks c ON c.lineage = g.lineage AND c.source = s.source;
