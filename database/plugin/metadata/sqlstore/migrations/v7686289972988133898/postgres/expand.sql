CREATE TABLE IF NOT EXISTS "pool_expiring_stake" ("pool_key_hash" BYTEA NOT NULL,"expiration_epoch" BIGINT NOT NULL,"utxo_stake" BIGINT NOT NULL DEFAULT 0,"reward_stake" BIGINT NOT NULL DEFAULT 0,"delegators" BIGINT NOT NULL DEFAULT 0,"funded" BIGINT NOT NULL DEFAULT 0,PRIMARY KEY ("pool_key_hash","expiration_epoch"));
CREATE INDEX IF NOT EXISTS "idx_pool_expiring_stake_expiration" ON "pool_expiring_stake"("expiration_epoch");
ALTER TABLE "reward_stake_capture_base" ADD COLUMN "expiry_epoch" BIGINT NOT NULL DEFAULT 0;
