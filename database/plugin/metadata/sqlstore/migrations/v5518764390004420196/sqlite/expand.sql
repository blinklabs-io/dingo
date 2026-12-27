-- The full credential index spans every epoch's rows, and each epoch writes
-- about a million rows into it at random positions, so its page writes grow
-- with the reward history. The reads that run while a node replays the chain
-- look up only credits not yet folded into account.reward, which this partial
-- index holds; it stays resident, and the full index is deferred with the
-- other secondary indexes. Every such reader writes the predicate as NOT
-- folded so the planner can match it.
CREATE INDEX IF NOT EXISTS `idx_reward_account_output_credential_unfolded`
    ON `reward_account_output`
       (`credential_tag`, `staking_key`, `epoch`, `pool_key_hash`,
        `reward_type`)
    WHERE NOT `folded`;
