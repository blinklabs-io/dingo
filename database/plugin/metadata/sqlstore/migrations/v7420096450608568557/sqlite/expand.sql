-- A search for an asset name under any policy resolves the name to its
-- identities before reading their holdings. The unique key leads with the
-- policy, so without this index that lookup reads every identity.
CREATE INDEX IF NOT EXISTS `idx_asset_identity_name`
    ON `asset_identity` (`name`);
