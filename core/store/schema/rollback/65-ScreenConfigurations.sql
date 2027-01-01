BEGIN IMMEDIATE;
CREATE TEMP TABLE AtScreenConfigurations (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO AtScreenConfigurations SELECT
    (SELECT user_version FROM pragma_user_version)=65
    AND NOT EXISTS(SELECT 1 FROM ScreenConfigurations);
DROP TABLE AtScreenConfigurations;
DROP TABLE ScreenConfigurations;
PRAGMA user_version=64;
COMMIT;
