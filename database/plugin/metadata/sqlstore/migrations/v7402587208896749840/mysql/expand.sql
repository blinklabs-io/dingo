-- block_identity's hash uniqueness moves from a table constraint to the named
-- index idx_block_identity_hash, which the IndexerDB writer can drop during a
-- catch-up and rebuild afterwards. The new index is created first, so no
-- moment has neither.
CREATE UNIQUE INDEX `idx_block_identity_hash` ON `block_identity` (`hash`(255));
DROP INDEX `hash` ON `block_identity`;
