BEGIN IMMEDIATE;
CREATE TEMP TABLE AtFolderUnmount (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO AtFolderUnmount SELECT
    (SELECT user_version FROM pragma_user_version)=63;
DROP TABLE AtFolderUnmount;
DELETE FROM Folders WHERE Unmounted=1 AND Id NOT IN (SELECT WorkspaceId FROM Sessions);
ALTER TABLE Folders DROP COLUMN Unmounted;
PRAGMA user_version=62;
COMMIT;
