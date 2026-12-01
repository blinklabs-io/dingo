-- drep_pending_credit holds, per reward round epoch and DRep, the unfolded
-- reward credits of the active accounts delegating to it. The backfill fills it.
CREATE TABLE IF NOT EXISTS `drep_pending_credit` (`epoch` integer NOT NULL,`drep_type` integer NOT NULL,`drep` blob NOT NULL,`amount` integer NOT NULL DEFAULT 0,PRIMARY KEY (`epoch`,`drep_type`,`drep`));
