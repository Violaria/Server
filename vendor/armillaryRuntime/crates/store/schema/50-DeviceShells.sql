-- Principals and keys that open Sessions may open shells on their devices.
UPDATE "Principals" SET "Access" = json_set("Access", '$.Scopes', (
    SELECT json_group_array("Scope") FROM (
      SELECT value AS "Scope" FROM json_each("Principals"."Access", '$.Scopes')
      UNION ALL SELECT 'Devices:Shell' WHERE NOT EXISTS (SELECT 1 FROM json_each("Principals"."Access", '$.Scopes') WHERE value = 'Devices:Shell'))))
WHERE EXISTS (SELECT 1 FROM json_each("Principals"."Access", '$.Scopes') WHERE value = 'Sessions:Write');
UPDATE "PrincipalKeys" SET "Access" = json_set("Access", '$.Scopes', (
    SELECT json_group_array("Scope") FROM (
      SELECT value AS "Scope" FROM json_each("PrincipalKeys"."Access", '$.Scopes')
      UNION ALL SELECT 'Devices:Shell' WHERE NOT EXISTS (SELECT 1 FROM json_each("PrincipalKeys"."Access", '$.Scopes') WHERE value = 'Devices:Shell'))))
WHERE EXISTS (SELECT 1 FROM json_each("PrincipalKeys"."Access", '$.Scopes') WHERE value = 'Sessions:Write')
  AND "DeviceId" IS NULL;
