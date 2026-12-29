-- reward_account_output clustered on its natural key, which the rowid layout
-- held a second time in a unique index. The backfill copies the rows and swaps
-- this table in under the original name.
CREATE TABLE IF NOT EXISTS `reward_account_output_clustered` (
    `staking_key` blob NOT NULL,
    `pool_key_hash` blob NOT NULL,
    `reward_type` varchar(16) NOT NULL,
    `epoch` integer NOT NULL,
    `credential_tag` integer NOT NULL DEFAULT 0,
    `amount` text NOT NULL,
    `spendable` numeric NOT NULL,
    `guarded` numeric NOT NULL DEFAULT false,
    `captured_slot` integer NOT NULL,
    `boundary_slot` integer NOT NULL,
    `folded` boolean NOT NULL DEFAULT false,
    PRIMARY KEY (`epoch`, `pool_key_hash`, `credential_tag`, `staking_key`,
        `reward_type`)
) WITHOUT ROWID;

-- Every slot an epoch's outputs were captured at. A rollback finds the epochs
-- to visit here; an index on captured_slot would carry the whole key of every
-- output. A pair no output has any more costs one seek.
CREATE TABLE IF NOT EXISTS reward_account_output_slot (
    captured_slot integer NOT NULL,
    epoch integer NOT NULL,
    PRIMARY KEY (captured_slot, epoch)
) WITHOUT ROWID;
