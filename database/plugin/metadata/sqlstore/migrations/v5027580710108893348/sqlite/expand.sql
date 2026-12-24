-- pool_live_stake.funded counts a pool's delegators that hold a positive
-- utxo_stake plus reward_stake. The backfill fills it from the rows present
-- at upgrade.
ALTER TABLE `pool_live_stake` ADD COLUMN `funded` integer NOT NULL DEFAULT 0;
