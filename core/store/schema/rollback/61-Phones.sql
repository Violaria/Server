BEGIN IMMEDIATE;
CREATE TEMP TABLE BeforePhones (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO BeforePhones SELECT
    (SELECT user_version FROM pragma_user_version)=61
    AND NOT EXISTS(SELECT 1 FROM Phones)
    AND NOT EXISTS(SELECT 1 FROM PhoneChanges)
    AND NOT EXISTS(SELECT 1 FROM Devices WHERE json_type(Capabilities,'$.Phones') IS NOT NULL)
    AND NOT EXISTS(SELECT 1 FROM Configs WHERE Kind IN ('Recipes','RecipeFamilies') AND Body LIKE '%"Phones"%')
    AND NOT EXISTS(SELECT 1 FROM Principals WHERE Access LIKE '%"Phones%')
    AND NOT EXISTS(SELECT 1 FROM PrincipalKeys WHERE Access LIKE '%"Phones%');
DROP TABLE BeforePhones;
DROP TABLE PhoneChanges;
DROP TABLE PhoneBindings;
DROP TABLE Phones;
PRAGMA user_version=60;
COMMIT;
