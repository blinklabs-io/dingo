-- One pool's stake rows in a delta epoch, which the pool history counts for
-- every epoch it lists, are the spans with that pool_key_hash and
-- first_epoch <= epoch <= last_epoch. The last_epoch indexes cannot seek the
-- pool under a last_epoch range, so each count walked every span still
-- current at the epoch. Leading with the pool bounds the read to the pool's
-- own spans whatever the epoch.
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_pool_first_last`
    ON `reward_stake_input_span` (`pool_key_hash`, `first_epoch`, `last_epoch`);
