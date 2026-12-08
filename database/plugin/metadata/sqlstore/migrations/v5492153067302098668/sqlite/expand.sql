-- redeemer_data names each redeemer of a transaction by the Blake2b-256 hash
-- of its data, so a datum lookup finds data that was only ever carried as a
-- redeemer argument. The bytes stay in redeemer; a row joins back to its
-- redeemer on (transaction_id, tag, index).
CREATE TABLE IF NOT EXISTS `redeemer_data` (`transaction_id` integer NOT NULL,`tag` integer NOT NULL,`index` integer NOT NULL,`hash` blob NOT NULL,PRIMARY KEY (`transaction_id`,`tag`,`index`),CONSTRAINT `fk_redeemer_data_transaction` FOREIGN KEY (`transaction_id`) REFERENCES `transaction`(`id`) ON DELETE CASCADE);
