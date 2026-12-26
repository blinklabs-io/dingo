-- Hold each address once. This is the MySQL form of the SQLite expand: MySQL
-- indexes a BLOB column by a prefix, and a unique key over `address` would be
-- a key over its first 255 bytes, so two distinct addresses that agree on
-- them would be one dictionary row and INSERT IGNORE would drop the second.
-- The identity key is therefore address_hash, the SHA-256 of the whole
-- address, which every writer of the table fills; the prefix index only
-- serves the lookup by value. It is an ordinary column, not a generated one,
-- so a copy or a dump that names every column can write it back.
CREATE TABLE IF NOT EXISTS `address` (`id` BIGINT AUTO_INCREMENT PRIMARY KEY,`address` blob NOT NULL,`address_hash` BINARY(32) NOT NULL,UNIQUE KEY `uni_address_address_hash` (`address_hash`),KEY `idx_address_address_prefix` (`address`(255)));
CREATE TABLE IF NOT EXISTS `utxo_address_dictionary` (`utxo_id` BIGINT PRIMARY KEY,`address_id` BIGINT NOT NULL,`tx_id` BIGINT,`output_idx` BIGINT,`slot` BIGINT,`block_index` BIGINT,CONSTRAINT `fk_utxo_address_dictionary_utxo` FOREIGN KEY (`utxo_id`) REFERENCES `utxo`(`id`) ON DELETE CASCADE,CONSTRAINT `fk_utxo_address_dictionary_address` FOREIGN KEY (`address_id`) REFERENCES `address`(`id`));
