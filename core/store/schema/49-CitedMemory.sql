-- Every collection of an original, oldest first: the same text is one source,
-- and each memory write, backfill or earlier capture that collected it adds a row.
CREATE TABLE "MemorySourceProvenances" (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Provenance" TEXT NOT NULL,
  "OriginSession" TEXT GENERATED ALWAYS AS (json_extract("Provenance",'$.SessionId')) STORED,
  "OriginRun" TEXT GENERATED ALWAYS AS (json_extract("Provenance",'$.RunId')) STORED,
  "OriginKind" TEXT GENERATED ALWAYS AS (json_extract("Provenance",'$.Kind')) STORED,
  "OriginRecord" TEXT GENERATED ALWAYS AS (json_extract("Provenance",'$.RecordId')) STORED,
  "OriginBlock" INTEGER GENERATED ALWAYS AS (COALESCE(json_extract("Provenance",'$.BlockIndex'), -1)) STORED,
  UNIQUE ("Authority", "SpaceId", "SourceId", "Provenance")
);
CREATE INDEX MemorySourceProvenanceOrigin ON MemorySourceProvenances (Authority, SpaceId, OriginSession, OriginKind, OriginRun, OriginRecord, OriginBlock);
INSERT INTO MemorySourceProvenances (Authority, SpaceId, SourceId, Provenance)
SELECT Authority, SpaceId, SourceId, Provenance FROM MemoryCaptures ORDER BY Sequence;

-- The text people wrote and Agents replied in each Session, for history search.
CREATE VIRTUAL TABLE "MessageText" USING fts5("Text", "SessionId" UNINDEXED, "MessageId" UNINDEXED, tokenize = 'trigram');
