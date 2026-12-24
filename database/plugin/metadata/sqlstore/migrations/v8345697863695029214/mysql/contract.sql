CREATE INDEX `idx_utxo_created_position`
    ON `utxo` (`created_slot`, `created_block_index`, `output_idx`, `tx_id`);
