-- pool_expiring_stake splits the part of pool_live_stake held by delegators
-- whose account has a CIP-0163 expiration_epoch by that epoch, so a gated
-- stake capture subtracts the delegators expired before its epoch.
-- reward_stake_capture_base.expiry_epoch records the gate epoch of the
-- capture that began last. The backfill fills pool_expiring_stake.
CREATE TABLE IF NOT EXISTS `pool_expiring_stake` (`pool_key_hash` blob NOT NULL,`expiration_epoch` integer NOT NULL,`utxo_stake` integer NOT NULL DEFAULT 0,`reward_stake` integer NOT NULL DEFAULT 0,`delegators` integer NOT NULL DEFAULT 0,`funded` integer NOT NULL DEFAULT 0,PRIMARY KEY (`pool_key_hash`,`expiration_epoch`));
CREATE INDEX IF NOT EXISTS `idx_pool_expiring_stake_expiration` ON `pool_expiring_stake`(`expiration_epoch`);
ALTER TABLE `reward_stake_capture_base` ADD COLUMN `expiry_epoch` integer NOT NULL DEFAULT 0;
