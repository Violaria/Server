-- Administrators manage mobile terminals like every other resource: each
-- principal and key that holds Principals:Write receives the four mobile
-- scopes and every terminal. A key or principal limited to listed terminals
-- keeps its list. Device connection keys are left as they are.
CREATE TEMP TABLE PhoneScopes (Scope TEXT NOT NULL);
INSERT INTO PhoneScopes VALUES ('Phones:Read'),('Phones:Manage'),('Phones:Use'),('Phones:Control');
CREATE TEMP TABLE PhoneAdministrators (Kind TEXT NOT NULL, Id TEXT NOT NULL);
INSERT INTO PhoneAdministrators SELECT 'Principal', Id FROM Principals
    WHERE EXISTS(SELECT 1 FROM json_each(Access,'$.Scopes') WHERE value='Principals:Write')
      AND coalesce(json_extract(Access,'$.Grants.Phones.Kind'),'All')='All';
INSERT INTO PhoneAdministrators SELECT 'Key', KeyId FROM PrincipalKeys
    WHERE RevokedAt IS NULL AND DeviceId IS NULL
      AND EXISTS(SELECT 1 FROM json_each(Access,'$.Scopes') WHERE value='Principals:Write')
      AND coalesce(json_extract(Access,'$.Grants.Phones.Kind'),'All')='All';
UPDATE Principals SET Access=json_set(Access,
        '$.Scopes', (SELECT json_group_array(value) FROM (
            SELECT value FROM json_each(Principals.Access,'$.Scopes')
            UNION ALL SELECT Scope FROM PhoneScopes
            WHERE Scope NOT IN (SELECT value FROM json_each(Principals.Access,'$.Scopes')))),
        '$.Grants.Phones', json('{"Kind":"All"}'))
    WHERE Id IN (SELECT Id FROM PhoneAdministrators WHERE Kind='Principal');
UPDATE PrincipalKeys SET Access=json_set(Access,
        '$.Scopes', (SELECT json_group_array(value) FROM (
            SELECT value FROM json_each(PrincipalKeys.Access,'$.Scopes')
            UNION ALL SELECT Scope FROM PhoneScopes
            WHERE Scope NOT IN (SELECT value FROM json_each(PrincipalKeys.Access,'$.Scopes')))),
        '$.Grants.Phones', json('{"Kind":"All"}'))
    WHERE KeyId IN (SELECT Id FROM PhoneAdministrators WHERE Kind='Key');
DROP TABLE PhoneAdministrators;
DROP TABLE PhoneScopes;
