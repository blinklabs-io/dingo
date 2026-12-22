DROP INDEX CONCURRENTLY IF EXISTS "idx_reward_account_output_pending_unfolded";
CREATE INDEX CONCURRENTLY "idx_reward_account_output_pending_unfolded"
    ON "reward_account_output"("spendable", "guarded", "folded", "epoch")
    WHERE "spendable" = TRUE AND "guarded" = FALSE AND "folded" = FALSE;
