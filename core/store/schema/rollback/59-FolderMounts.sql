BEGIN IMMEDIATE;
CREATE TEMP TABLE AtFolderMounts (Empty INTEGER CHECK(Empty=1));
INSERT OR ROLLBACK INTO AtFolderMounts SELECT
    (SELECT user_version FROM pragma_user_version)=59;
DROP TABLE AtFolderMounts;
ALTER TABLE Folders DROP COLUMN DeviceMode;
ALTER TABLE Folders DROP COLUMN HostMode;
PRAGMA user_version=58;
COMMIT;
