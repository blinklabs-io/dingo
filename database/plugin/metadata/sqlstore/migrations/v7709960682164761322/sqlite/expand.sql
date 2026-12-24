-- The epoch-boundary read of open stake input spans selects one span of each
-- credential's history. The credential index returns every span the
-- credential has had, each fetched from the table only to be discarded, so the
-- read grows with the number of epochs the credential has been through. This
-- index holds only the open spans; the read names the same WHERE term so
-- SQLite can match it.
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_open`
    ON `reward_stake_input_span` (`credential_tag`, `staking_key`)
    WHERE `last_epoch` = 9223372036854775807;
