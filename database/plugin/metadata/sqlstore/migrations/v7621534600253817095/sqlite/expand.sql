-- One row per distinct minted asset holding the position of its first mint or
-- burn event, so the asset listing reads a page from an index instead of
-- grouping asset_mint_burn. The backfill fills it from the existing events.
-- Both indexes end in the primary key columns, so each serves its listing
-- (all assets, or one policy's) with no table read.
CREATE TABLE IF NOT EXISTS `minted_asset` (`policy_id` blob NOT NULL,`name` blob NOT NULL,`first_slot` integer NOT NULL,`first_tx_index` integer NOT NULL,PRIMARY KEY (`policy_id`,`name`)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS `idx_minted_asset_first` ON `minted_asset`(`first_slot`,`first_tx_index`,`policy_id`,`name`);
CREATE INDEX IF NOT EXISTS `idx_minted_asset_policy_first` ON `minted_asset`(`policy_id`,`first_slot`,`first_tx_index`,`name`);
