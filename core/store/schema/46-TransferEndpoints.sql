-- Direct transfers are tried at the source's addresses rather than over a
-- network named on both devices: a transfer records the address the
-- destination reached and the key that seals its chunks.
ALTER TABLE "Transfers" RENAME COLUMN "Network" TO "Endpoint";
ALTER TABLE "Transfers" ADD COLUMN "Key" TEXT;
