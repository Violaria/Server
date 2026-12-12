-- Transfers recorded before direct transfers were tried at addresses kept the
-- name of a network where the address they reached now goes.
UPDATE "Transfers" SET "Endpoint" = NULL
WHERE "Endpoint" IS NOT NULL AND instr("Endpoint", ':') = 0;
