-- utxo_rebuild has replaced utxo, which lost its indexes with the drop. An
-- interrupted contract phase reruns whole: the index statements are
-- idempotent, and the runner skips a DROP COLUMN whose column is gone.
CREATE UNIQUE INDEX IF NOT EXISTS `idx_utxo_tx_id_output_idx`
    ON `utxo`(`tx_id`, `output_idx`);
CREATE UNIQUE INDEX IF NOT EXISTS `idx_utxo_collateral_return_for_tx_id`
    ON `utxo`(`collateral_return_for_tx_id`)
    WHERE collateral_return_for_tx_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS `idx_utxo_added_slot` ON `utxo`(`added_slot`);
CREATE INDEX IF NOT EXISTS `idx_utxo_payment_key` ON `utxo`(`payment_key`);
CREATE INDEX IF NOT EXISTS `idx_utxo_staking_key` ON `utxo`(`staking_key`)
    WHERE staking_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS `idx_utxo_created_position`
    ON `utxo`(`created_slot`, `created_block_index`, `output_idx`, `tx_id`);
CREATE INDEX IF NOT EXISTS `idx_utxo_staking_amount`
    ON `utxo`(`credential_tag`, `staking_key`, `amount`)
    WHERE staking_key IS NOT NULL;
-- Script outputs only: an index over every output's payment_script would be
-- offered to the exact-address lookups, which bind it, and chosen over
-- idx_utxo_payment_key when statistics are absent.
CREATE INDEX IF NOT EXISTS `idx_utxo_payment_script_amount`
    ON `utxo`(`amount`) WHERE payment_script = TRUE;
CREATE INDEX IF NOT EXISTS `idx_utxo_datum_hash` ON `utxo`(`datum_hash`)
    WHERE datum_hash IS NOT NULL;
CREATE INDEX IF NOT EXISTS `idx_utxo_spend_slot` ON `utxo_spend`(`slot`);
CREATE INDEX IF NOT EXISTS `idx_utxo_spend_spender_tx_id`
    ON `utxo_spend`(`spender_tx_id`);
-- Holdings carry no spend state: a live holding is one whose output has no
-- spend row.
DROP INDEX IF EXISTS `idx_asset_holding_asset_deleted`;
ALTER TABLE `asset_holding` DROP COLUMN `deleted_slot`;
CREATE INDEX IF NOT EXISTS `idx_asset_holding_asset_id`
    ON `asset_holding`(`asset_id`);
