-- governance_ratify_tally holds, per boundary, the tally of each active
-- proposal and, for one RATIFY held to its thresholds (evaluated), its
-- verdict. DRep and SPO columns are lovelace, committee columns member counts;
-- a denominator is the group's active total less its abstentions. A NULL
-- threshold is a group that does not gate the action; the met columns are NULL
-- for a proposal RATIFY did not evaluate.
CREATE TABLE IF NOT EXISTS `governance_ratify_tally` (`id` integer PRIMARY KEY AUTOINCREMENT,`epoch` integer NOT NULL,`boundary_slot` integer NOT NULL,`proposal_id` integer NOT NULL,`evaluation_order` integer NOT NULL,`evaluated` numeric NOT NULL,`accepted` numeric NOT NULL,`reason` text NOT NULL,`drep_yes` integer NOT NULL,`drep_no` integer NOT NULL,`drep_abstain` integer NOT NULL,`drep_denominator` integer NOT NULL,`drep_threshold` text,`drep_met` numeric,`spo_yes` integer NOT NULL,`spo_no` integer NOT NULL,`spo_abstain` integer NOT NULL,`spo_denominator` integer NOT NULL,`spo_threshold` text,`spo_met` numeric,`cc_yes` integer NOT NULL,`cc_no` integer NOT NULL,`cc_abstain` integer NOT NULL,`cc_denominator` integer NOT NULL,`cc_threshold` text,`cc_met` numeric);
CREATE UNIQUE INDEX IF NOT EXISTS `idx_governance_ratify_tally_epoch_proposal` ON `governance_ratify_tally`(`epoch`,`proposal_id`);
CREATE INDEX IF NOT EXISTS `idx_governance_ratify_tally_proposal_epoch` ON `governance_ratify_tally`(`proposal_id`,`epoch`);
CREATE INDEX IF NOT EXISTS `idx_governance_ratify_tally_boundary_slot` ON `governance_ratify_tally`(`boundary_slot`);
