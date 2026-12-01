-- A spend is an appended row keyed by the spent output, not an update of the
-- output's row. An output with no utxo_spend row is live. The backfill copies
-- the spent rows of utxo into utxo_spend.
CREATE TABLE IF NOT EXISTS `utxo_spend` (
    `utxo_id` BIGINT NOT NULL PRIMARY KEY,
    `spender_tx_id` BIGINT,
    `slot` BIGINT NOT NULL,
    CONSTRAINT `fk_utxo_spend_utxo` FOREIGN KEY (`utxo_id`)
        REFERENCES `utxo`(`id`) ON DELETE CASCADE,
    CONSTRAINT `fk_utxo_spend_spender` FOREIGN KEY (`spender_tx_id`)
        REFERENCES `transaction`(`id`)
);
