-- drep_expiring_power and drep_expiring_pending_credit split the part of
-- drep_voting_power and drep_pending_credit that comes from accounts with a
-- CIP-0163 expiration_epoch by that epoch, so a gated read subtracts the
-- accounts expired before its epoch. The backfill fills them.
CREATE TABLE IF NOT EXISTS `drep_expiring_power` (`drep_type` integer NOT NULL,`drep` blob NOT NULL,`expiration_epoch` integer NOT NULL,`power` integer NOT NULL DEFAULT 0,`missing` integer NOT NULL DEFAULT 0,PRIMARY KEY (`drep_type`,`drep`,`expiration_epoch`));
CREATE TABLE IF NOT EXISTS `drep_expiring_pending_credit` (`epoch` integer NOT NULL,`drep_type` integer NOT NULL,`drep` blob NOT NULL,`expiration_epoch` integer NOT NULL,`amount` integer NOT NULL DEFAULT 0,PRIMARY KEY (`epoch`,`drep_type`,`drep`,`expiration_epoch`));
