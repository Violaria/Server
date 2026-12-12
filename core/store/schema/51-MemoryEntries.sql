-- Long-term memory is short entries in source archives; document memory spaces go away.
DROP TABLE "MemoryDocuments";
DROP TABLE "MemoryReceipts";
DELETE FROM "ConfigDeletions" WHERE "Kind" = 'MemorySpaces';
DELETE FROM "Configs" WHERE "Kind" = 'MemorySpaces';
