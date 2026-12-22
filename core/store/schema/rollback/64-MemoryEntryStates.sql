BEGIN IMMEDIATE;
CREATE TEMP TABLE AtMemoryEntryStates (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO AtMemoryEntryStates SELECT
    (SELECT user_version FROM pragma_user_version)=64;
DROP TABLE AtMemoryEntryStates;
DROP TABLE MemoryEntryVerifications;
DROP TABLE MemoryEntryStates;
PRAGMA user_version=63;
COMMIT;
