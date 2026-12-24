-- Dropping a column drops the indexes and the foreign key over it.
DROP INDEX IF EXISTS "idx_utxo_spent_at_tx_id";
DROP INDEX IF EXISTS "idx_utxo_staking_deleted_amount";
DROP INDEX IF EXISTS "idx_utxo_deleted_staking_amount";
DROP INDEX IF EXISTS "idx_utxo_deleted_payment_script";
DROP INDEX IF EXISTS "idx_utxo_live_datum_hash";
ALTER TABLE "utxo" DROP COLUMN IF EXISTS "spent_at_tx_id";
ALTER TABLE "utxo" DROP COLUMN IF EXISTS "deleted_slot";
CREATE INDEX IF NOT EXISTS "idx_utxo_staking_amount"
    ON "utxo"("credential_tag", "staking_key", "amount")
    WHERE "staking_key" IS NOT NULL;
-- Script outputs only: see the SQLite contract.
CREATE INDEX IF NOT EXISTS "idx_utxo_payment_script_amount"
    ON "utxo"("amount") WHERE "payment_script" = TRUE;
CREATE INDEX IF NOT EXISTS "idx_utxo_datum_hash" ON "utxo"("datum_hash")
    WHERE "datum_hash" IS NOT NULL;
CREATE INDEX IF NOT EXISTS "idx_utxo_spend_slot" ON "utxo_spend"("slot");
CREATE INDEX IF NOT EXISTS "idx_utxo_spend_spender_tx_id"
    ON "utxo_spend"("spender_tx_id");
DROP INDEX IF EXISTS "idx_asset_holding_asset_deleted";
ALTER TABLE "asset_holding" DROP COLUMN IF EXISTS "deleted_slot";
CREATE INDEX IF NOT EXISTS "idx_asset_holding_asset_id"
    ON "asset_holding"("asset_id");
