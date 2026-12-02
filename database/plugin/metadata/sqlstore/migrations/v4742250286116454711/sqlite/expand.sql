-- A reward snapshot's stake inputs are kept as spans: one credential's values
-- for the epochs first_epoch through last_epoch (last_epoch is the largest
-- integer while the values are still current). reward_stake_input_epoch marks
-- each epoch held this way and records its slots and credential count.
-- Epochs already in reward_stake_input stay readable there.
CREATE TABLE IF NOT EXISTS `reward_stake_input_span` (`id` integer PRIMARY KEY AUTOINCREMENT,`pool_key_hash` blob NOT NULL,`staking_key` blob NOT NULL,`credential_tag` integer NOT NULL DEFAULT 0,`first_epoch` integer NOT NULL,`last_epoch` integer NOT NULL,`stake` text NOT NULL,`owner` numeric NOT NULL DEFAULT false,`registered` numeric NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS `idx_reward_stake_input_span_cred_first` ON `reward_stake_input_span`(`credential_tag`,`staking_key`,`first_epoch`);
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_first` ON `reward_stake_input_span`(`first_epoch`);
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_last_first` ON `reward_stake_input_span`(`last_epoch`,`first_epoch`);
CREATE TABLE IF NOT EXISTS `reward_stake_input_epoch` (`epoch` integer PRIMARY KEY,`captured_slot` integer NOT NULL,`boundary_slot` integer NOT NULL,`row_count` integer NOT NULL);
