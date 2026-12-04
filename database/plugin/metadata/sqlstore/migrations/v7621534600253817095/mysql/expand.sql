-- See the SQLite expand phase. The key columns are bounded VARBINARY rather
-- than BLOB: MySQL indexes a BLOB only by a prefix, and an index with a
-- prefix column cannot supply the listing order. The indexes are declared
-- with the table because MySQL has no CREATE INDEX IF NOT EXISTS.
CREATE TABLE IF NOT EXISTS `minted_asset` (`policy_id` VARBINARY(255) NOT NULL,`name` VARBINARY(255) NOT NULL,`first_slot` BIGINT NOT NULL,`first_tx_index` BIGINT NOT NULL,PRIMARY KEY (`policy_id`,`name`),INDEX `idx_minted_asset_first` (`first_slot`,`first_tx_index`,`policy_id`,`name`),INDEX `idx_minted_asset_policy_first` (`policy_id`,`first_slot`,`first_tx_index`,`name`));
