BEGIN IMMEDIATE;
CREATE TEMP TABLE AtScreenTime (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO AtScreenTime SELECT
    (SELECT user_version FROM pragma_user_version)=69
    AND NOT EXISTS(SELECT 1 FROM ScreenTime)
    AND NOT EXISTS(SELECT 1 FROM ScreenAllowances);
DROP TABLE AtScreenTime;
DROP TABLE ScreenTime;
DROP TABLE ScreenAllowances;
PRAGMA user_version=68;
COMMIT;
