-- Running total of live script-locked lovelace, as cumulative checkpoint
-- rows: each row is the sum of every change at or below its slot. The
-- backfill seeds it from a scan; the contract drops the index the scan used.
CREATE TABLE IF NOT EXISTS `script_locked_supply` (`slot` BIGINT NOT NULL PRIMARY KEY,`total` BIGINT NOT NULL);
