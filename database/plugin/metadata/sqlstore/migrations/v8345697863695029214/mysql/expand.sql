-- created_slot and created_block_index hold an output's creation position:
-- its producer's application slot and block index, or added_slot and 0 while
-- the producer is unapplied. Kupo match history orders by that position, which
-- otherwise needs applied_transaction and cannot be indexed. The backfill
-- fills existing rows, then the ordering index is built.
ALTER TABLE `utxo` ADD COLUMN `created_slot` BIGINT NULL;
ALTER TABLE `utxo` ADD COLUMN `created_block_index` BIGINT NULL;
