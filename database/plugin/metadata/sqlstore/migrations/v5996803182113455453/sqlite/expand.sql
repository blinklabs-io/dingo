-- drep_stake_snapshot holds, per epoch, the DRep stake distribution the
-- epoch's opening boundary froze for RATIFY: one row per DRep, with an empty
-- drep for the predefined types 2 and 3.
CREATE TABLE IF NOT EXISTS `drep_stake_snapshot` (`id` integer PRIMARY KEY AUTOINCREMENT,`epoch` integer NOT NULL,`drep_type` integer NOT NULL,`drep` blob NOT NULL,`amount` integer NOT NULL,`boundary_slot` integer NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS `idx_drep_stake_snapshot_epoch_drep` ON `drep_stake_snapshot`(`epoch`,`drep_type`,`drep`);
CREATE INDEX IF NOT EXISTS `idx_drep_stake_snapshot_drep_epoch` ON `drep_stake_snapshot`(`drep_type`,`drep`,`epoch`);
CREATE INDEX IF NOT EXISTS `idx_drep_stake_snapshot_boundary_slot` ON `drep_stake_snapshot`(`boundary_slot`);
