-- The IndexerDB keeps the CBOR entry of an output and of a transaction in the
-- row it describes: a 52-byte offset into a block, or the output's raw CBOR
-- once its block has expired. The backfill copies the entries of utxo_offset
-- and transaction_offset into these columns; the contract phase drops the
-- tables.
ALTER TABLE "utxo" ADD COLUMN "cbor_offset" bytea;
ALTER TABLE "applied_transaction" ADD COLUMN "cbor_offset" bytea;
