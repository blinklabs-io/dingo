-- An account on a predefined DRep carries the chain position of the newest
-- certificate delegating it there, so the DRep's delegator page is one range
-- of an index instead of a sort of every delegation the DRep ever received.
-- The backfill fills the position of accounts already on a predefined DRep;
-- an account with no such certificate, such as one restored from a ledger
-- snapshot, keeps position 0.
ALTER TABLE `account` ADD COLUMN `drep_delegation_slot` integer NOT NULL DEFAULT 0;
ALTER TABLE `account` ADD COLUMN `drep_delegation_block_index` integer NOT NULL DEFAULT 0;
ALTER TABLE `account` ADD COLUMN `drep_delegation_cert_index` integer NOT NULL DEFAULT 0;
