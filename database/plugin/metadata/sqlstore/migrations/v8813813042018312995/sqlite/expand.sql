-- A payment credential's transaction page reads its address_transaction rows
-- in chain order. Over payment_key alone the page sorted every row of the
-- credential, which for a busy credential is over a million rows. With the
-- position and transaction id in the key the page reads its rows in order from
-- the index alone and stops, and payment_key still leads for every other
-- payment lookup, so this index replaces the payment_key one.
CREATE INDEX IF NOT EXISTS `idx_addr_tx_payment_position` ON `address_transaction`(`payment_key`, `slot`, `tx_index`, `transaction_id`);
DROP INDEX IF EXISTS `idx_addr_tx_payment`;
