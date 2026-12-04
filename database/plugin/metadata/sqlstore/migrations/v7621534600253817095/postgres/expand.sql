-- See the SQLite expand phase.
CREATE TABLE IF NOT EXISTS "minted_asset" ("policy_id" BYTEA NOT NULL,"name" BYTEA NOT NULL,"first_slot" BIGINT NOT NULL,"first_tx_index" BIGINT NOT NULL,PRIMARY KEY ("policy_id","name"));
CREATE INDEX IF NOT EXISTS "idx_minted_asset_first" ON "minted_asset"("first_slot","first_tx_index","policy_id","name");
CREATE INDEX IF NOT EXISTS "idx_minted_asset_policy_first" ON "minted_asset"("policy_id","first_slot","first_tx_index","name");
