-- An offer recorded before direct transfers were tried at addresses names a
-- single address; the transfers that hold one have ended, and keep none.
UPDATE "Transfers" SET "Offer" = NULL
WHERE "Offer" IS NOT NULL AND json_extract("Offer", '$.Endpoints') IS NULL;
