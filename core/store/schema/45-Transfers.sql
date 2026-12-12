-- Files copied between devices: the transfer, approved as a Job with the
-- same ID, and its chunks of 8 MiB, staged on the Host or delivered.
CREATE TABLE "Transfers" (
  "Id" TEXT PRIMARY KEY,
  "SessionId" TEXT NOT NULL,
  "PrincipalId" TEXT NOT NULL,
  "SourceDevice" TEXT NOT NULL,
  "SourcePath" TEXT NOT NULL,
  "TargetDevice" TEXT NOT NULL,
  "TargetPath" TEXT NOT NULL,
  "Manifest" TEXT NOT NULL,
  "Mode" TEXT NOT NULL,
  "Network" TEXT,
  "Ticket" TEXT,
  "Offer" TEXT,
  "State" TEXT NOT NULL,
  "CreatedAt" TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  "ExpiresAt" TEXT NOT NULL,
  "FinishedAt" TEXT
);
CREATE INDEX "TransfersByPrincipal" ON "Transfers"("PrincipalId","CreatedAt");
CREATE TABLE "TransferChunks" (
  "TransferId" TEXT NOT NULL REFERENCES "Transfers"("Id") ON DELETE CASCADE,
  "File" INTEGER NOT NULL,
  "Chunk" INTEGER NOT NULL,
  "Bytes" INTEGER NOT NULL,
  "Sha256" TEXT NOT NULL,
  "State" TEXT NOT NULL,
  PRIMARY KEY ("TransferId","File","Chunk")
);
