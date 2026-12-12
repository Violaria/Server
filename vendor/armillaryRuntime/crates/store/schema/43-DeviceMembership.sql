-- Devices join the Host: a number per principal that is never given again,
-- a device credential, a registration lease and revocation.
ALTER TABLE "Devices" ADD COLUMN "Number" INTEGER;
ALTER TABLE "Devices" ADD COLUMN "KeyId" TEXT;
ALTER TABLE "Devices" ADD COLUMN "LeaseExpiresAt" TEXT;
ALTER TABLE "Devices" ADD COLUMN "RevokedAt" TEXT;
UPDATE "Devices" SET
  "Number" = (SELECT COUNT(*) FROM "Devices" d WHERE d."PrincipalId" = "Devices"."PrincipalId" AND d.rowid <= "Devices".rowid),
  "LeaseExpiresAt" = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+90 days');
CREATE UNIQUE INDEX "DevicesByNumber" ON "Devices" ("PrincipalId", "Number");
-- The last number each principal gave a device.
CREATE TABLE "DeviceNumbers" (
  "PrincipalId" TEXT PRIMARY KEY,
  "Last" INTEGER NOT NULL
);
INSERT INTO "DeviceNumbers" ("PrincipalId", "Last")
  SELECT "PrincipalId", MAX("Number") FROM "Devices" GROUP BY "PrincipalId";
-- The device a key is the credential of.
ALTER TABLE "PrincipalKeys" ADD COLUMN "DeviceId" TEXT;
-- Principals and keys that open Sessions may join devices; principals may
-- also hold device credentials.
UPDATE "Principals" SET "Access" = json_set("Access", '$.Scopes', (
    SELECT json_group_array("Scope") FROM (
      SELECT value AS "Scope" FROM json_each("Principals"."Access", '$.Scopes')
      UNION ALL SELECT 'Devices:Join' WHERE NOT EXISTS (SELECT 1 FROM json_each("Principals"."Access", '$.Scopes') WHERE value = 'Devices:Join')
      UNION ALL SELECT 'Devices:Connect' WHERE NOT EXISTS (SELECT 1 FROM json_each("Principals"."Access", '$.Scopes') WHERE value = 'Devices:Connect'))))
WHERE EXISTS (SELECT 1 FROM json_each("Principals"."Access", '$.Scopes') WHERE value = 'Sessions:Write');
UPDATE "PrincipalKeys" SET "Access" = json_set("Access", '$.Scopes', (
    SELECT json_group_array("Scope") FROM (
      SELECT value AS "Scope" FROM json_each("PrincipalKeys"."Access", '$.Scopes')
      UNION ALL SELECT 'Devices:Join' WHERE NOT EXISTS (SELECT 1 FROM json_each("PrincipalKeys"."Access", '$.Scopes') WHERE value = 'Devices:Join'))))
WHERE EXISTS (SELECT 1 FROM json_each("PrincipalKeys"."Access", '$.Scopes') WHERE value = 'Sessions:Write');
