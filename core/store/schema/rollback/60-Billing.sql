BEGIN IMMEDIATE;
CREATE TEMP TABLE AtBilling (Empty INTEGER CHECK(Empty=1));
INSERT OR ROLLBACK INTO AtBilling SELECT
    (SELECT user_version FROM pragma_user_version)=60
    AND NOT EXISTS(SELECT 1 FROM GatewayBilling)
    AND NOT EXISTS(SELECT 1 FROM GatewayReestimates);
DROP TABLE AtBilling;
DROP TABLE GatewayReestimates;
DROP TABLE GatewayBilling;
PRAGMA user_version=59;
COMMIT;
