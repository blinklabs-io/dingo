-- The ledger allows a relay port of 0 and pool metadata with an empty URL and
-- an empty hash, so a stored value cannot tell them from an absent port or
-- absent metadata. These flags record the presence. NULL marks a row written
-- before this version, whose presence readers infer from the values as before.
ALTER TABLE `pool_registration_relay` ADD COLUMN `port_present` boolean;
ALTER TABLE `pool_registration` ADD COLUMN `metadata_present` boolean;
