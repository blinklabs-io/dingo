-- The pending-round reads select only unfolded spendable credits, and a folded
-- credit is never read through this index again. Over every row the index
-- grew with the reward history; with the flags as the index predicate it holds
-- only the unfolded credits. The flags stay as the leading columns, constant
-- within the index, so a read that names them as equalities still seeks an
-- epoch in row-id order from the index alone, and no reader's plan changes.
-- Every reader writes the predicate in the same form, so the planner can
-- match it.
DROP INDEX IF EXISTS `idx_reward_account_output_pending_round`;
CREATE INDEX IF NOT EXISTS `idx_reward_account_output_pending_round`
    ON `reward_account_output`(`spendable`, `guarded`, `folded`, `epoch`)
    WHERE `spendable` = TRUE AND `guarded` = FALSE AND `folded` = FALSE;
