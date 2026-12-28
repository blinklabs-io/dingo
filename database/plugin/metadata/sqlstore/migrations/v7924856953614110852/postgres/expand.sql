CREATE TABLE IF NOT EXISTS reward_account_output_clustered (
    staking_key bytea NOT NULL,
    pool_key_hash bytea NOT NULL,
    reward_type varchar(16) NOT NULL,
    epoch bigint NOT NULL,
    credential_tag bigint NOT NULL DEFAULT 0,
    amount text NOT NULL,
    spendable boolean NOT NULL,
    guarded boolean NOT NULL DEFAULT false,
    captured_slot bigint NOT NULL,
    boundary_slot bigint NOT NULL,
    folded boolean NOT NULL DEFAULT false,
    CONSTRAINT reward_account_output_natural_pkey PRIMARY KEY
        (epoch, pool_key_hash, credential_tag, staking_key, reward_type)
);

-- Every slot an epoch's outputs were captured at. A rollback finds the epochs
-- to visit here; an index on captured_slot would carry the whole key of every
-- output. A pair no output has any more costs one seek.
CREATE TABLE IF NOT EXISTS reward_account_output_slot (
    captured_slot bigint NOT NULL,
    epoch bigint NOT NULL,
    PRIMARY KEY (captured_slot, epoch)
);
