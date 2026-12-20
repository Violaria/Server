BEGIN IMMEDIATE;
CREATE TEMP TABLE AtAdministratorPhones (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO AtAdministratorPhones SELECT (SELECT user_version FROM pragma_user_version)=62;
DROP TABLE AtAdministratorPhones;
PRAGMA user_version=61;
COMMIT;
