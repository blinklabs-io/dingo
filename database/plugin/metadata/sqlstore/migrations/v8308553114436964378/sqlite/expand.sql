-- A spend is an appended row keyed by the spent output, not an update of the
-- output's row. An output with no utxo_spend row is live. The backfill copies
-- the spent rows of utxo into utxo_spend and, on SQLite, into utxo_rebuild,
-- which replaces utxo once it holds every output without the columns the spend
-- rows supersede; the contract phase builds the secondary indexes.
CREATE TABLE IF NOT EXISTS `utxo_spend` (
    `utxo_id` integer PRIMARY KEY,
    `spender_tx_id` integer,
    `slot` integer NOT NULL,
    CONSTRAINT `fk_utxo_spend_utxo` FOREIGN KEY (`utxo_id`)
        REFERENCES `utxo`(`id`) ON DELETE CASCADE,
    CONSTRAINT `fk_utxo_spend_spender` FOREIGN KEY (`spender_tx_id`)
        REFERENCES `transaction`(`id`)
);
CREATE TABLE IF NOT EXISTS `utxo_rebuild` (
    `id` integer PRIMARY KEY AUTOINCREMENT,
    `tx_id` integer NOT NULL,
    `output_idx` integer NOT NULL,
    `collateral_return_for_tx_id` integer,
    `payment_key` blob,
    `staking_key` blob,
    `credential_tag` integer NOT NULL DEFAULT 0,
    `datum_hash` blob,
    `amount` text,
    `payment_script` numeric,
    `added_slot` integer,
    `created_slot` integer,
    `created_block_index` integer,
    `cbor_offset` blob,
    CONSTRAINT `fk_utxo_tx` FOREIGN KEY (`tx_id`)
        REFERENCES `transaction`(`id`),
    CONSTRAINT `fk_utxo_collateral_return_tx` FOREIGN KEY
        (`collateral_return_for_tx_id`) REFERENCES `transaction`(`id`)
);
