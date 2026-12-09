-- The reward precompute reads a delta epoch's stake inputs one pool-key-hash
-- range at a time. With only (last_epoch, first_epoch), each range read walks
-- every span still current at the epoch, so a boundary costs its chunk count
-- times its delegator count. Naming each last_epoch value the epoch's spans
-- can hold lets this index seek the pool range under each one. It replaces
-- (last_epoch, first_epoch): every other span read constrains last_epoch
-- first and finds first_epoch here too.
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_last_pool_first`
    ON `reward_stake_input_span` (`last_epoch`, `pool_key_hash`, `first_epoch`);
DROP INDEX IF EXISTS `idx_reward_stake_input_span_last_first`;
