-- What a memory entry is and how well it held. A source version is immutable
-- and content-addressed; this state changes as the entry is verified.
CREATE TABLE MemoryEntryStates (
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "Kind" TEXT NOT NULL CHECK ("Kind" IN ('Fact','Lesson')),
  "Tools" TEXT,
  "CreatedAt" TEXT NOT NULL,
  "VerifiedAt" TEXT,
  "Held" INTEGER NOT NULL DEFAULT 0 CHECK ("Held" >= 0),
  "Failed" INTEGER NOT NULL DEFAULT 0 CHECK ("Failed" >= 0),
  PRIMARY KEY ("Authority", "SpaceId", "SourceId")
);
CREATE TABLE MemoryEntryVerifications (
  "Sequence" INTEGER PRIMARY KEY AUTOINCREMENT,
  "Authority" TEXT NOT NULL,
  "SpaceId" TEXT NOT NULL,
  "SourceId" TEXT NOT NULL,
  "OperationId" TEXT NOT NULL,
  "Held" INTEGER NOT NULL CHECK ("Held" IN (0,1)),
  "Note" TEXT,
  "SessionId" TEXT,
  "RunId" TEXT,
  "At" TEXT NOT NULL,
  UNIQUE ("Authority", "SpaceId", "OperationId")
);
INSERT INTO MemoryEntryStates (Authority, SpaceId, SourceId, Kind, CreatedAt)
SELECT Authority, SpaceId, SourceId, 'Fact', strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
FROM MemorySourceHeads WHERE SourceId LIKE 'Entry:%' AND Deleted = 0;
