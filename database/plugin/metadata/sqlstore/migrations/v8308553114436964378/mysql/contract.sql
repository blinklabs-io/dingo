-- MySQL keeps the remaining columns of an index when one is dropped, so the
-- indexes over the dropped columns are dropped by name first.
ALTER TABLE `utxo` DROP FOREIGN KEY `fk_utxo_spent_at_tx`;
DROP INDEX `idx_utxo_spent_at_tx_id` ON `utxo`;
DROP INDEX `idx_utxo_staking_deleted_amount` ON `utxo`;
DROP INDEX `idx_utxo_deleted_staking_amount` ON `utxo`;
DROP INDEX `idx_utxo_deleted_payment_script` ON `utxo`;
DROP INDEX `idx_utxo_live_datum_hash` ON `utxo`;
ALTER TABLE `utxo` DROP COLUMN `spent_at_tx_id`;
ALTER TABLE `utxo` DROP COLUMN `deleted_slot`;
CREATE INDEX `idx_utxo_staking_amount`
    ON `utxo`(`credential_tag`, `staking_key`(255), `amount`(255));
CREATE INDEX `idx_utxo_payment_script_amount`
    ON `utxo`(`payment_script`, `amount`(255));
CREATE INDEX `idx_utxo_datum_hash` ON `utxo`(`datum_hash`(32));
CREATE INDEX `idx_utxo_spend_slot` ON `utxo_spend`(`slot`);
CREATE INDEX `idx_utxo_spend_spender_tx_id` ON `utxo_spend`(`spender_tx_id`);
-- The new index serves the foreign key on asset_id before the old one, which
-- served it, can be dropped.
CREATE INDEX `idx_asset_holding_asset_id` ON `asset_holding`(`asset_id`);
DROP INDEX `idx_asset_holding_asset_deleted` ON `asset_holding`;
ALTER TABLE `asset_holding` DROP COLUMN `deleted_slot`;
