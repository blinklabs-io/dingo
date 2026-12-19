-- The delegator page of a predefined DRep walks this index in delegation
-- order; the trailing columns are its tie-breaks.
CREATE INDEX IF NOT EXISTS `idx_account_drep_type_delegation_position` ON `account`(`drep_type`,`active`,`drep_delegation_slot`,`drep_delegation_block_index`,`drep_delegation_cert_index`,`added_slot`,`credential_tag`,`staking_key`);
