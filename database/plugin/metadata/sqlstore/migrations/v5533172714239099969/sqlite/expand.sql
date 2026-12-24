-- asset_holding carries its output's deleted_slot, so an asset's live holdings
-- are one range of an index on (asset_id, deleted_slot) instead of every
-- holding the asset ever had: spending an output keeps its holdings, which
-- serve spent-output history. Existing rows start live; the backfill copies
-- deleted_slot from each spent output, then the contract phase builds the
-- index and drops the asset_id index it replaces.
ALTER TABLE `asset_holding` ADD COLUMN `deleted_slot` integer DEFAULT 0;
