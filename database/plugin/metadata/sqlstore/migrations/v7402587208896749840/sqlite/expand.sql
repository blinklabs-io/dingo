-- block_identity's hash uniqueness moves from a table constraint to the named
-- index idx_block_identity_hash, which the IndexerDB writer can drop during a
-- catch-up and rebuild afterwards. SQLite cannot drop a table constraint, so
-- the table is rebuilt with its ids, and keeps its autoincrement high-water
-- mark.
CREATE TABLE IF NOT EXISTS `block_identity_named` (`id` integer PRIMARY KEY AUTOINCREMENT,`hash` blob NOT NULL);
INSERT INTO `block_identity_named` (`id`,`hash`) SELECT `id`,`hash` FROM `block_identity`;
DELETE FROM sqlite_sequence WHERE name = 'block_identity_named';
INSERT INTO sqlite_sequence (name, seq) SELECT 'block_identity_named', seq FROM sqlite_sequence WHERE name = 'block_identity';
DROP TABLE `block_identity`;
ALTER TABLE `block_identity_named` RENAME TO `block_identity`;
CREATE UNIQUE INDEX IF NOT EXISTS `idx_block_identity_hash` ON `block_identity`(`hash`);
