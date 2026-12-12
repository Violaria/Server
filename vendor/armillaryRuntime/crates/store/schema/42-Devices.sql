-- Computers are called devices.
ALTER TABLE "Computers" RENAME TO "Devices";
ALTER TABLE "Folders" RENAME COLUMN "ComputerId" TO "DeviceId";
DROP INDEX IF EXISTS "ComputersByName";
CREATE UNIQUE INDEX IF NOT EXISTS "DevicesByName" ON "Devices" ("PrincipalId", "Name");
