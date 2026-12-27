-- block_identity's hash uniqueness moves from a table constraint to the named
-- index idx_block_identity_hash, which the IndexerDB writer can drop during a
-- catch-up and rebuild afterwards.
CREATE UNIQUE INDEX IF NOT EXISTS "idx_block_identity_hash" ON "block_identity"("hash");
ALTER TABLE "block_identity" DROP CONSTRAINT IF EXISTS "block_identity_hash_key";
