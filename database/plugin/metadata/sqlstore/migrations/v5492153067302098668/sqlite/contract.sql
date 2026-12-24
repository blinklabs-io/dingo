-- Built after the backfill has filled the table, rather than maintained row by
-- row while it does.
CREATE INDEX IF NOT EXISTS `idx_redeemer_data_hash` ON `redeemer_data`(`hash`);
