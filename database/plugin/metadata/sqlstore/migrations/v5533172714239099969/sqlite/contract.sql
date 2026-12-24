-- asset_id leads, so the index still serves every reader of an asset's whole
-- history; deleted_slot = 0 bounds a read to the live holdings.
CREATE INDEX IF NOT EXISTS `idx_asset_holding_asset_deleted` ON `asset_holding`(`asset_id`, `deleted_slot`, `utxo_id`);
DROP INDEX IF EXISTS `idx_asset_holding_asset_id`;
