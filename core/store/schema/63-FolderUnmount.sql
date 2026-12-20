-- A folder unmounted on the Host keeps its row and its Sessions, which the
-- Host does not find until the folder is mounted again.
ALTER TABLE Folders ADD COLUMN Unmounted INTEGER NOT NULL DEFAULT 0;
-- The guest of a sandbox goes by the sandbox's name.
UPDATE OR IGNORE Devices SET Name=(SELECT Id FROM Sandboxes WHERE DeviceId=Devices.Id)
    WHERE Id IN (SELECT DeviceId FROM Sandboxes);
