-- Live stake per pool: the sums over the registered, delegated
-- reward_live_stake rows of each pool, and the pending reward credits of those
-- credentials. The network live stake sums these rows over the active pools,
-- so it does not visit every delegator. The backfill fills it from the rows
-- present at upgrade.
CREATE TABLE IF NOT EXISTS `pool_live_stake` (
    `pool_key_hash` VARBINARY(255) NOT NULL PRIMARY KEY,
    `utxo_stake` BIGINT NOT NULL DEFAULT 0,
    `reward_stake` BIGINT NOT NULL DEFAULT 0,
    `pending_reward` BIGINT NOT NULL DEFAULT 0,
    `delegators` BIGINT NOT NULL DEFAULT 0
);
