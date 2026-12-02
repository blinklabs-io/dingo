-- reward_stake_dirty holds the credentials whose reward_live_stake row changed
-- since the last epoch-boundary stake capture began. reward_stake_capture_base
-- records the capture that last began: its epoch, whether its stored stake
-- inputs are complete (valid), and the earlier epoch its dirty set is
-- measured against (base_epoch, -1 when the capture read every credential).
-- With no row, or valid false, the next capture reads every credential.
CREATE TABLE IF NOT EXISTS `reward_stake_dirty` (`credential_tag` integer NOT NULL,`staking_key` blob NOT NULL,PRIMARY KEY (`credential_tag`,`staking_key`));
CREATE TABLE IF NOT EXISTS `reward_stake_capture_base` (`id` integer PRIMARY KEY,`epoch` integer NOT NULL,`valid` numeric NOT NULL,`base_epoch` integer NOT NULL);
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_owner_last` ON `reward_stake_input_span`(`owner`,`last_epoch`);
