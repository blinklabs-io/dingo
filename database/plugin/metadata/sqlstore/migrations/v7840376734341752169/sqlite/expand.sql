-- Rollback must find prior canonical datum witnesses without reading every witness.
CREATE INDEX IF NOT EXISTS idx_plutus_data_carrier ON plutus_data(data, transaction_id);
