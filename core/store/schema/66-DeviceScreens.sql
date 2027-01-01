-- Inventory-only devices have neither keys nor workspaces.
CREATE TABLE ScreenDevices (
    Id TEXT PRIMARY KEY, PrincipalId TEXT NOT NULL, Name TEXT NOT NULL,
    UNIQUE (PrincipalId,Name)
);
CREATE TABLE DeviceScreens (
    PrincipalId TEXT NOT NULL, TargetId TEXT NOT NULL, BindingRevision INTEGER NOT NULL,
    DeviceId TEXT NOT NULL, NodeId TEXT NOT NULL REFERENCES Devices(Id) ON DELETE CASCADE,
    Driver TEXT NOT NULL, Endpoint TEXT NOT NULL,
    PRIMARY KEY (PrincipalId,TargetId,BindingRevision),
    UNIQUE (NodeId,Driver,Endpoint),
    FOREIGN KEY (PrincipalId,TargetId,BindingRevision)
        REFERENCES ScreenConfigurations(PrincipalId,TargetId,BindingRevision) ON DELETE CASCADE
);
-- A disconnected device keeps its assignments. A forgotten device does not.
CREATE TRIGGER DetachDeviceScreens BEFORE DELETE ON Devices
BEGIN
    DELETE FROM DeviceScreens WHERE DeviceId=OLD.Id OR NodeId=OLD.Id;
END;
CREATE TRIGGER InvalidateDetachedScreen BEFORE DELETE ON DeviceScreens
BEGIN
    UPDATE ScreenConfigurations SET Revision=Revision+1,Configuration=json_set(Configuration,'$.Revision',Revision+1)
        WHERE PrincipalId=OLD.PrincipalId AND TargetId=OLD.TargetId AND BindingRevision=OLD.BindingRevision;
END;
