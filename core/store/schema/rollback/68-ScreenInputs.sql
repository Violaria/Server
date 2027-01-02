BEGIN IMMEDIATE;
CREATE TEMP TABLE AtScreenInputs (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO AtScreenInputs SELECT
    (SELECT user_version FROM pragma_user_version)=68
    AND NOT EXISTS(SELECT 1 FROM ScreenInputs);
DROP TABLE AtScreenInputs;
DROP TRIGGER DetachRecordInput;
DROP TRIGGER DetachDeviceInput;
DROP TRIGGER ForgetRemovedPlacements;
DROP TRIGGER ForgetReplacedPlacements;
ALTER TABLE DeviceScreens DROP COLUMN Placement;
DROP TABLE ScreenInputs;
PRAGMA user_version=67;
COMMIT;
