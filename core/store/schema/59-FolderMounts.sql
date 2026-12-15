-- A mounted folder has a mode on each side: the Host's and the device's.
ALTER TABLE Folders ADD COLUMN HostMode TEXT NOT NULL DEFAULT 'ReadWrite';
ALTER TABLE Folders ADD COLUMN DeviceMode TEXT NOT NULL DEFAULT 'ReadWrite';
