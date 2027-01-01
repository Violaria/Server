BEGIN IMMEDIATE;
CREATE TEMP TABLE AtDeviceScreens (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO AtDeviceScreens SELECT
    (SELECT user_version FROM pragma_user_version)=66
    AND NOT EXISTS(SELECT 1 FROM DeviceScreens)
    AND NOT EXISTS(SELECT 1 FROM ScreenDevices);
DROP TABLE AtDeviceScreens;
DROP TRIGGER InvalidateDetachedScreen;
DROP TRIGGER DetachDeviceScreens;
DROP TABLE DeviceScreens;
DROP TABLE ScreenDevices;
PRAGMA user_version=65;
COMMIT;
