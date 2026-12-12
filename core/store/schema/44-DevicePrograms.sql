-- What a device reports about itself, the SHA-256 of that report and when
-- it came; the programs the operator allowed, each with its digest.
ALTER TABLE "Devices" ADD COLUMN "Capabilities" TEXT;
ALTER TABLE "Devices" ADD COLUMN "CapabilitiesDigest" TEXT;
ALTER TABLE "Devices" ADD COLUMN "CapabilitiesAt" TEXT;
ALTER TABLE "Devices" ADD COLUMN "AllowedPrograms" TEXT NOT NULL DEFAULT '[]';
-- Remote commands run on devices; execution nodes and their receipts are gone.
DROP TABLE "RemoteExecutions";
UPDATE "Principals" SET "Access" = json_set("Access", '$.Scopes', (
    SELECT json_group_array(value) FROM json_each("Principals"."Access", '$.Scopes') WHERE value <> 'Executions:Run'))
WHERE EXISTS (SELECT 1 FROM json_each("Principals"."Access", '$.Scopes') WHERE value = 'Executions:Run');
UPDATE "PrincipalKeys" SET "Access" = json_set("Access", '$.Scopes', (
    SELECT json_group_array(value) FROM json_each("PrincipalKeys"."Access", '$.Scopes') WHERE value <> 'Executions:Run'))
WHERE EXISTS (SELECT 1 FROM json_each("PrincipalKeys"."Access", '$.Scopes') WHERE value = 'Executions:Run');
