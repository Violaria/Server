-- One input channel per computer, shared by its screens.
CREATE TABLE ScreenInputs (
    PrincipalId TEXT NOT NULL, DeviceId TEXT NOT NULL,
    NodeId TEXT NOT NULL REFERENCES Devices(Id) ON DELETE CASCADE,
    Driver TEXT NOT NULL, Endpoint TEXT NOT NULL,
    Revision INTEGER NOT NULL CHECK(Revision>0),
    Input TEXT NOT NULL CHECK(json_valid(Input)),
    PRIMARY KEY (PrincipalId,DeviceId),
    UNIQUE (NodeId,Driver,Endpoint)
);
ALTER TABLE DeviceScreens ADD COLUMN Placement TEXT CHECK(Placement IS NULL OR json_valid(Placement));
-- A placement was measured with one input. Any other input measures again.
CREATE TRIGGER ForgetReplacedPlacements AFTER UPDATE ON ScreenInputs
BEGIN
    UPDATE DeviceScreens SET Placement=NULL WHERE PrincipalId=OLD.PrincipalId AND DeviceId=OLD.DeviceId;
END;
CREATE TRIGGER ForgetRemovedPlacements AFTER DELETE ON ScreenInputs
BEGIN
    UPDATE DeviceScreens SET Placement=NULL WHERE PrincipalId=OLD.PrincipalId AND DeviceId=OLD.DeviceId;
END;
CREATE TRIGGER DetachDeviceInput BEFORE DELETE ON Devices
BEGIN
    DELETE FROM ScreenInputs WHERE DeviceId=OLD.Id;
END;
CREATE TRIGGER DetachRecordInput BEFORE DELETE ON ScreenDevices
BEGIN
    DELETE FROM ScreenInputs WHERE PrincipalId=OLD.PrincipalId AND DeviceId=OLD.Id;
END;
