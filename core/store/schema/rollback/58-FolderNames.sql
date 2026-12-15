BEGIN IMMEDIATE;
CREATE TEMP TABLE AtFolderNames (Empty INTEGER CHECK(Empty=1));
INSERT OR ROLLBACK INTO AtFolderNames SELECT
    (SELECT user_version FROM pragma_user_version)=58;
DROP TABLE AtFolderNames;
ALTER TABLE Folders DROP COLUMN Name;
PRAGMA user_version=57;
COMMIT;
