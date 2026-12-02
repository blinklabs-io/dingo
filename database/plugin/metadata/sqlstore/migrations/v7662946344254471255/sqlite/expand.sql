-- drep_voting_power holds each DRep's voting power: the reward balance and
-- reward_live_stake UTxO total of its active delegators. The backfill fills it.
CREATE TABLE IF NOT EXISTS `drep_voting_power` (`drep_type` integer NOT NULL,`drep` blob NOT NULL,`power` integer NOT NULL DEFAULT 0,`missing` integer NOT NULL DEFAULT 0,PRIMARY KEY (`drep_type`,`drep`));
