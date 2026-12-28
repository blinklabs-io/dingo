CREATE TABLE commit_timestamp (
    id INTEGER PRIMARY KEY,
    timestamp INTEGER
);

CREATE TABLE node_settings (
    id INTEGER PRIMARY KEY,
    storage_mode TEXT NOT NULL,
    network TEXT NOT NULL
);

CREATE TABLE node_settings_gate (
    name           TEXT PRIMARY KEY,
    value          TEXT NOT NULL,
    recorded_epoch INTEGER NOT NULL,
    recorded_slot  INTEGER NOT NULL
);

CREATE TABLE tip (
    hash BLOB,
    id INTEGER PRIMARY KEY,
    slot INTEGER,
    block_number INTEGER
);

CREATE TABLE network_state (
    id INTEGER PRIMARY KEY,
    treasury TEXT NOT NULL,
    reserves TEXT NOT NULL,
    slot INTEGER NOT NULL UNIQUE
);

CREATE TABLE sync_state (
    sync_key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE epoch (
    nonce BLOB,
    evolving_nonce BLOB,
    candidate_nonce BLOB,
    last_epoch_block_nonce BLOB,
    id INTEGER PRIMARY KEY,
    epoch_id INTEGER UNIQUE,
    start_slot INTEGER,
    era_id INTEGER,
    slot_length INTEGER,
    length_in_slots INTEGER
);

CREATE TABLE block_nonce (
    slot INTEGER NOT NULL,
    hash BLOB NOT NULL,
    ordinal INTEGER NOT NULL,
    nonce BLOB,
    is_checkpoint BOOLEAN,
    PRIMARY KEY (slot, hash)
) WITHOUT ROWID;

CREATE TABLE datum (
    hash BLOB NOT NULL UNIQUE,
    raw_datum BLOB NOT NULL,
    id INTEGER PRIMARY KEY,
    added_slot INTEGER NOT NULL
);

CREATE TABLE script (
    hash BLOB UNIQUE,
    content BLOB,
    id INTEGER PRIMARY KEY,
    created_slot INTEGER,
    type INTEGER
);

CREATE TABLE pparams (
    cbor BLOB,
    id INTEGER PRIMARY KEY,
    added_slot INTEGER,
    epoch INTEGER,
    era_id INTEGER
);

CREATE TABLE pparam_update (
    genesis_hash BLOB,
    cbor BLOB,
    id INTEGER PRIMARY KEY,
    added_slot INTEGER,
    epoch INTEGER
);

CREATE TABLE network_donation (
    id INTEGER PRIMARY KEY,
    slot INTEGER NOT NULL UNIQUE,
    epoch INTEGER NOT NULL,
    amount INTEGER NOT NULL
);

CREATE TABLE import_checkpoint (
    id INTEGER PRIMARY KEY,
    import_key TEXT NOT NULL UNIQUE,
    phase TEXT NOT NULL
);

CREATE TABLE backfill_checkpoint (
    id INTEGER PRIMARY KEY,
    phase TEXT NOT NULL UNIQUE,
    last_slot INTEGER,
    last_index_id INTEGER,
    last_block_hash BLOB,
    total_slots INTEGER,
    started_at DATETIME,
    updated_at DATETIME,
    completed BOOLEAN
);

CREATE TABLE constitution (
    id INTEGER PRIMARY KEY,
    anchor_url TEXT NOT NULL,
    anchor_hash BLOB NOT NULL,
    policy_hash BLOB,
    added_slot INTEGER NOT NULL UNIQUE,
    deleted_slot INTEGER
);

CREATE TABLE committee_member (
    id INTEGER PRIMARY KEY,
    cold_credential_tag INTEGER NOT NULL DEFAULT 0,
    cold_cred_hash BLOB NOT NULL,
    expires_epoch INTEGER NOT NULL,
    term_start_slot INTEGER NOT NULL,
    term_start_slot_set BOOLEAN NOT NULL DEFAULT FALSE,
    added_slot INTEGER NOT NULL,
    deleted_slot INTEGER,
    UNIQUE (cold_credential_tag, cold_cred_hash, added_slot)
);

CREATE TABLE committee_quorum (
    quorum TEXT,
    id INTEGER PRIMARY KEY,
    added_slot INTEGER NOT NULL UNIQUE
);

CREATE TABLE pool_stake_snapshot (
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL,
    snapshot_type TEXT NOT NULL,
    pool_key_hash BLOB NOT NULL,
    total_stake TEXT NOT NULL,
    stake_denominator TEXT NOT NULL DEFAULT '0',
    delegator_count INTEGER NOT NULL,
    captured_slot INTEGER NOT NULL,
    vrf_key_hash BLOB,
    leios_key_public BLOB,
    leios_key_possession_proof BLOB,
    leios_key_registration_epoch INTEGER,
    calculation_version INTEGER NOT NULL DEFAULT 0,
    reward_account_auto_vote INTEGER NOT NULL DEFAULT 0,
    reward_account_auto_vote_resolved BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (epoch, snapshot_type, pool_key_hash)
);

CREATE TABLE epoch_summary (
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL UNIQUE,
    total_active_stake TEXT NOT NULL,
    total_pool_count INTEGER NOT NULL,
    total_delegators INTEGER NOT NULL,
    epoch_nonce BLOB,
    boundary_slot INTEGER NOT NULL,
    snapshot_ready BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE reward_ada_pots (
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL UNIQUE,
    treasury TEXT NOT NULL,
    reserves TEXT NOT NULL,
    fees TEXT NOT NULL,
    rewards TEXT NOT NULL,
    captured_slot INTEGER NOT NULL,
    imported_epoch_fees TEXT
);

CREATE TABLE reward_snapshot (
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL,
    snapshot_type TEXT NOT NULL,
    total_active_stake TEXT NOT NULL,
    total_pool_count INTEGER NOT NULL,
    total_delegators INTEGER NOT NULL,
    captured_slot INTEGER NOT NULL,
    boundary_slot INTEGER NOT NULL,
    epoch_nonce BLOB,
    protocol_version INTEGER NOT NULL,
    authoritative BOOLEAN NOT NULL DEFAULT FALSE,
    calculation_version INTEGER NOT NULL DEFAULT 0,
    excluded_active_stake TEXT,
    UNIQUE (epoch, snapshot_type)
);

CREATE TABLE reward_seed_failure (
    epoch INTEGER NOT NULL,
    snapshot_type TEXT NOT NULL,
    failure_reason TEXT NOT NULL,
    captured_slot INTEGER NOT NULL,
    PRIMARY KEY (epoch, snapshot_type)
);

CREATE TABLE imported_pool_block_count (
    epoch INTEGER NOT NULL,
    pool_key_hash BLOB NOT NULL,
    blocks_produced INTEGER NOT NULL,
    captured_slot INTEGER NOT NULL,
    PRIMARY KEY (epoch, pool_key_hash)
);

CREATE TABLE imported_epoch_block_total (
    epoch INTEGER NOT NULL,
    total_blocks INTEGER NOT NULL,
    captured_slot INTEGER NOT NULL,
    PRIMARY KEY (epoch)
);

CREATE TABLE reward_pool_input (
    margin TEXT,
    pool_key_hash BLOB NOT NULL,
    reward_account BLOB,
    blocks_produced INTEGER,
    total_blocks_in_epoch INTEGER,
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL,
    pledge TEXT NOT NULL,
    delegated_stake TEXT NOT NULL,
    owner_stake TEXT NOT NULL DEFAULT '0',
    cost TEXT NOT NULL,
    delegator_count INTEGER NOT NULL,
    reward_account_credential_tag INTEGER NOT NULL DEFAULT 0,
    captured_slot INTEGER NOT NULL,
    boundary_slot INTEGER NOT NULL,
    UNIQUE (epoch, pool_key_hash)
);

CREATE TABLE reward_stake_input (
    pool_key_hash BLOB NOT NULL,
    staking_key BLOB NOT NULL,
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL,
    credential_tag INTEGER NOT NULL DEFAULT 0,
    stake TEXT NOT NULL,
    owner BOOLEAN NOT NULL DEFAULT FALSE,
    registered BOOLEAN NOT NULL,
    captured_slot INTEGER NOT NULL,
    boundary_slot INTEGER NOT NULL,
    UNIQUE (epoch, pool_key_hash, credential_tag, staking_key)
);

CREATE TABLE reward_stake_input_span (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pool_key_hash BLOB NOT NULL,
    staking_key BLOB NOT NULL,
    credential_tag INTEGER NOT NULL DEFAULT 0,
    first_epoch INTEGER NOT NULL,
    last_epoch INTEGER NOT NULL,
    stake TEXT NOT NULL,
    owner BOOLEAN NOT NULL DEFAULT FALSE,
    registered BOOLEAN NOT NULL
);

CREATE TABLE reward_stake_input_epoch (
    epoch INTEGER PRIMARY KEY,
    captured_slot INTEGER NOT NULL,
    boundary_slot INTEGER NOT NULL,
    row_count INTEGER NOT NULL
);

CREATE TABLE reward_pool_output (
    apparent_performance TEXT,
    pool_key_hash BLOB NOT NULL,
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL,
    optimal_reward TEXT NOT NULL,
    total_reward TEXT NOT NULL,
    leader_reward TEXT NOT NULL,
    leader_reward_deficit TEXT NOT NULL DEFAULT '0',
    member_reward_total TEXT NOT NULL,
    owner_stake TEXT NOT NULL,
    undistributed TEXT NOT NULL,
    unspendable TEXT NOT NULL,
    captured_slot INTEGER NOT NULL,
    boundary_slot INTEGER NOT NULL,
    UNIQUE (epoch, pool_key_hash)
);

CREATE TABLE reward_account_output (
    staking_key BLOB NOT NULL,
    pool_key_hash BLOB NOT NULL,
    reward_type TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    credential_tag INTEGER NOT NULL DEFAULT 0,
    amount TEXT NOT NULL,
    spendable BOOLEAN NOT NULL,
    guarded BOOLEAN NOT NULL DEFAULT FALSE,
    captured_slot INTEGER NOT NULL,
    boundary_slot INTEGER NOT NULL,
    folded BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (
        epoch, pool_key_hash, credential_tag, staking_key, reward_type
    )
) WITHOUT ROWID;

CREATE TABLE midnight_asset_creates (
    id INTEGER PRIMARY KEY,
    address BLOB NOT NULL,
    quantity INTEGER NOT NULL,
    tx_hash BLOB NOT NULL,
    output_index INTEGER NOT NULL,
    block_number INTEGER NOT NULL,
    block_hash BLOB NOT NULL,
    tx_index INTEGER NOT NULL,
    block_timestamp_ms INTEGER NOT NULL,
    UNIQUE (tx_hash, output_index)
);

CREATE TABLE midnight_asset_spends (
    id INTEGER PRIMARY KEY,
    address BLOB NOT NULL,
    quantity INTEGER NOT NULL,
    spending_tx_hash BLOB NOT NULL,
    utxo_tx_hash BLOB NOT NULL,
    utxo_index INTEGER NOT NULL,
    block_number INTEGER NOT NULL,
    block_hash BLOB NOT NULL,
    tx_index INTEGER NOT NULL,
    block_timestamp_ms INTEGER NOT NULL,
    UNIQUE (utxo_tx_hash, utxo_index)
);

CREATE TABLE midnight_registrations (
    id INTEGER PRIMARY KEY,
    full_datum BLOB NOT NULL,
    tx_hash BLOB NOT NULL,
    output_index INTEGER NOT NULL,
    block_number INTEGER NOT NULL,
    block_hash BLOB NOT NULL,
    tx_index INTEGER NOT NULL,
    block_timestamp_ms INTEGER NOT NULL,
    UNIQUE (tx_hash, output_index)
);

CREATE TABLE midnight_deregistrations (
    id INTEGER PRIMARY KEY,
    full_datum BLOB NOT NULL,
    tx_hash BLOB NOT NULL,
    utxo_tx_hash BLOB NOT NULL,
    utxo_index INTEGER NOT NULL,
    block_number INTEGER NOT NULL,
    block_hash BLOB NOT NULL,
    tx_index INTEGER NOT NULL,
    block_timestamp_ms INTEGER NOT NULL,
    UNIQUE (utxo_tx_hash, utxo_index)
);

CREATE TABLE midnight_governance_datums (
    id INTEGER PRIMARY KEY,
    datum_type TEXT NOT NULL,
    tx_hash BLOB NOT NULL,
    output_index INTEGER NOT NULL,
    datum BLOB NOT NULL,
    block_number INTEGER NOT NULL,
    UNIQUE (datum_type, tx_hash, output_index)
);

CREATE TABLE midnight_ariadne_params (
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL UNIQUE,
    datum BLOB NOT NULL
);

CREATE TABLE midnight_ariadne_rollbacks (
    id INTEGER PRIMARY KEY,
    block_number INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    previous_exists BOOLEAN NOT NULL,
    previous_datum BLOB,
    UNIQUE (block_number, epoch)
);

CREATE TABLE midnight_candidate_removals (
    id INTEGER PRIMARY KEY,
    block_number INTEGER NOT NULL,
    tx_hash BLOB NOT NULL,
    output_index INTEGER NOT NULL,
    datum BLOB,
    UNIQUE (block_number, tx_hash, output_index)
);

CREATE TABLE midnight_epoch_transitions (
    block_number INTEGER PRIMARY KEY,
    previous_epoch INTEGER NOT NULL,
    previous_exists INTEGER NOT NULL
);

CREATE TABLE midnight_epoch_candidates (
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL UNIQUE,
    block_number INTEGER NOT NULL DEFAULT 0,
    candidates_cbor BLOB NOT NULL
);

CREATE TABLE midnight_committee_candidate_registrations (
    id INTEGER PRIMARY KEY,
    tx_hash BLOB NOT NULL,
    output_index INTEGER NOT NULL,
    block_number INTEGER NOT NULL,
    slot_number INTEGER NOT NULL,
    tx_index INTEGER NOT NULL,
    tx_inputs_cbor BLOB NOT NULL,
    UNIQUE (tx_hash, output_index)
);

CREATE TABLE offchain_metadata (
    fetched_at DATETIME,
    next_fetch_after DATETIME,
    created_at DATETIME,
    updated_at DATETIME,
    url TEXT NOT NULL,
    source_type TEXT NOT NULL,
    status TEXT NOT NULL,
    content_type TEXT,
    last_error TEXT,
    hash BLOB NOT NULL,
    body_hash BLOB,
    content BLOB,
    id INTEGER PRIMARY KEY,
    fetch_attempts INTEGER,
    last_http_status INTEGER,
    UNIQUE (source_type, url, hash)
);

CREATE TABLE token_registry_entry (
    created_at DATETIME,
    updated_at DATETIME,
    subject TEXT NOT NULL,
    name TEXT,
    ticker TEXT,
    description TEXT,
    url TEXT,
    logo TEXT,
    id INTEGER PRIMARY KEY,
    decimals INTEGER,
    UNIQUE (subject)
);

CREATE TABLE credential (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    hash BLOB NOT NULL,
    UNIQUE (hash)
);

CREATE TABLE utxo (
    id INTEGER PRIMARY KEY,
    tx_id INTEGER NOT NULL,
    output_idx INTEGER NOT NULL,
    collateral_return_for_tx_id INTEGER,
    payment_key_id INTEGER,
    staking_key_id INTEGER,
    credential_tag INTEGER NOT NULL DEFAULT 0,
    datum_id INTEGER,
    amount TEXT,
    payment_script BOOLEAN,
    added_slot INTEGER,
    created_slot INTEGER,
    created_block_index INTEGER,
    cbor_offset BLOB,
    UNIQUE (tx_id, output_idx)
);

CREATE TABLE utxo_spend (
    utxo_id INTEGER PRIMARY KEY,
    spender_tx_id INTEGER,
    slot INTEGER,
    FOREIGN KEY (utxo_id) REFERENCES utxo(id) ON DELETE CASCADE,
    FOREIGN KEY (spender_tx_id) REFERENCES "transaction"(id)
);

CREATE INDEX idx_utxo_spend_spender_tx_id ON utxo_spend(spender_tx_id);
CREATE INDEX idx_utxo_spend_slot ON utxo_spend(slot);

-- The running total of live script-locked lovelace: one row per slot whose
-- commit changed it, holding the total after that slot.
CREATE TABLE script_locked_supply (
    slot INTEGER PRIMARY KEY,
    total INTEGER NOT NULL
);

CREATE TABLE asset_identity (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    policy_id BLOB NOT NULL,
    name BLOB NOT NULL,
    UNIQUE (policy_id, name)
);

CREATE TABLE asset_holding (
    utxo_id INTEGER NOT NULL,
    asset_id INTEGER NOT NULL,
    amount TEXT,
    PRIMARY KEY (utxo_id, asset_id),
    FOREIGN KEY (utxo_id) REFERENCES utxo(id) ON DELETE CASCADE,
    FOREIGN KEY (asset_id) REFERENCES asset_identity(id)
) WITHOUT ROWID;

CREATE INDEX idx_asset_holding_asset_id ON asset_holding(asset_id);

CREATE TABLE address (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    address BLOB NOT NULL,
    UNIQUE (address)
);

CREATE TABLE utxo_address (
    utxo_id INTEGER PRIMARY KEY,
    address_id INTEGER NOT NULL,
    tx_id INTEGER,
    output_idx INTEGER,
    slot INTEGER,
    block_index INTEGER,
    FOREIGN KEY (utxo_id) REFERENCES utxo(id) ON DELETE CASCADE,
    FOREIGN KEY (address_id) REFERENCES address(id)
);

CREATE INDEX idx_utxo_address_order ON utxo_address(address_id, slot, block_index, output_idx, tx_id);

CREATE TABLE asset_mint_burn (
    transaction_id INTEGER NOT NULL,
    asset_id INTEGER NOT NULL,
    slot INTEGER NOT NULL,
    tx_index INTEGER NOT NULL,
    quantity TEXT NOT NULL,
    PRIMARY KEY (transaction_id, asset_id),
    FOREIGN KEY (transaction_id) REFERENCES "transaction"(id),
    FOREIGN KEY (asset_id) REFERENCES asset_identity(id)
) WITHOUT ROWID;

CREATE INDEX idx_asset_mint_burn_asset_id ON asset_mint_burn(asset_id, slot, tx_index);
CREATE INDEX idx_asset_mint_burn_slot ON asset_mint_burn(slot);

CREATE TABLE minted_asset (
    policy_id BLOB NOT NULL,
    name BLOB NOT NULL,
    first_slot INTEGER NOT NULL,
    first_tx_index INTEGER NOT NULL,
    PRIMARY KEY (policy_id, name)
) WITHOUT ROWID;

CREATE INDEX idx_minted_asset_first ON minted_asset(first_slot, first_tx_index, policy_id, name);
CREATE INDEX idx_minted_asset_policy_first ON minted_asset(policy_id, first_slot, first_tx_index, name);

CREATE TABLE account (
    staking_key BLOB,
    credential_tag INTEGER NOT NULL DEFAULT 0,
    pool BLOB,
    drep BLOB,
    id INTEGER PRIMARY KEY,
    added_slot INTEGER,
    created_slot INTEGER NOT NULL DEFAULT 0,
    certificate_id INTEGER,
    reward TEXT,
    drep_type INTEGER DEFAULT 0,
    active BOOLEAN DEFAULT TRUE,
    expiration_epoch INTEGER DEFAULT 0,
    UNIQUE (credential_tag, staking_key)
);

CREATE TABLE drep (
    anchor_url TEXT,
    credential BLOB,
    anchor_hash BLOB,
    id INTEGER PRIMARY KEY,
    added_slot INTEGER,
    credential_tag INTEGER NOT NULL DEFAULT 0,
    last_activity_epoch INTEGER DEFAULT 0,
    expiry_epoch INTEGER DEFAULT 0,
    active BOOLEAN DEFAULT TRUE,
    UNIQUE (credential_tag, credential)
);

CREATE TABLE drep_expiry_epoch_event (
    added_slot INTEGER PRIMARY KEY
);

CREATE TABLE registration_drep (
    anchor_url TEXT,
    drep_credential BLOB,
    anchor_hash BLOB,
    certificate_id INTEGER,
    id INTEGER PRIMARY KEY,
    credential_tag INTEGER NOT NULL DEFAULT 0,
    added_slot INTEGER,
    deposit_amount TEXT,
    UNIQUE (credential_tag, drep_credential, added_slot)
);

CREATE TABLE "transaction" (
    id INTEGER PRIMARY KEY,
    hash BLOB NOT NULL,
    UNIQUE (hash)
);

CREATE TABLE block_identity (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    hash BLOB NOT NULL,
    UNIQUE (hash)
);

CREATE TABLE applied_transaction (
    tx_id INTEGER PRIMARY KEY,
    block_id INTEGER,
    metadata BLOB,
    slot INTEGER,
    type INTEGER,
    fee TEXT,
    collateral_fee TEXT,
    ttl TEXT,
    block_index INTEGER,
    valid BOOLEAN,
    cbor_offset BLOB
);

CREATE TABLE address_transaction (
    id INTEGER PRIMARY KEY,
    payment_key_id INTEGER,
    payment_script BOOLEAN,
    staking_key_id INTEGER,
    credential_tag INTEGER NOT NULL DEFAULT 0,
    transaction_id INTEGER,
    slot INTEGER,
    tx_index INTEGER
);

CREATE TABLE address_transaction_rebuild_source (
    transaction_id INTEGER PRIMARY KEY
);

CREATE TABLE transaction_metadata_label (
    id INTEGER PRIMARY KEY,
    transaction_id INTEGER,
    label TEXT,
    slot INTEGER,
    cbor_value BLOB,
    json_value TEXT,
    UNIQUE (transaction_id, label)
);

-- Closure effects belong to the certifying RB for rollback, but execute on
-- its parent's unticked ledger state for epoch snapshots and fee accounting.
CREATE TABLE IF NOT EXISTS `leios_transaction_context` (
    `transaction_id` integer PRIMARY KEY NOT NULL,
    `slot` integer NOT NULL,
    FOREIGN KEY (`transaction_id`) REFERENCES `transaction`(`id`) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS `idx_leios_transaction_context_slot`
    ON `leios_transaction_context`(`slot`);
CREATE TABLE IF NOT EXISTS `drep_expiry_history` (
    `id` integer PRIMARY KEY AUTOINCREMENT,
    `credential_tag` integer NOT NULL,
    `credential` blob NOT NULL,
    `added_slot` integer NOT NULL,
    `last_activity_epoch` integer NOT NULL,
    `expiry_epoch` integer NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS `idx_drep_expiry_history_credential_slot`
    ON `drep_expiry_history`(`credential_tag`,`credential`,`added_slot`);
CREATE INDEX IF NOT EXISTS `idx_drep_expiry_history_added_slot`
    ON `drep_expiry_history`(`added_slot`);
CREATE TABLE IF NOT EXISTS `drep_dormancy_state` (
    `id` integer PRIMARY KEY CHECK (`id` = 1),
    `dormant_epochs` integer NOT NULL
);
CREATE TABLE IF NOT EXISTS `drep_dormancy_history` (
    `id` integer PRIMARY KEY AUTOINCREMENT,
    `added_slot` integer NOT NULL,
    `previous_dormant_epochs` integer NOT NULL
);
CREATE INDEX IF NOT EXISTS `idx_drep_dormancy_history_slot`
    ON `drep_dormancy_history`(`added_slot`);
CREATE TABLE IF NOT EXISTS `drep_delegator` (
    `id` integer PRIMARY KEY AUTOINCREMENT,
    `drep_credential_tag` integer NOT NULL,
    `drep_credential` blob NOT NULL,
    `stake_credential_tag` integer NOT NULL,
    `stake_credential` blob NOT NULL,
    `added_slot` integer NOT NULL,
    `removed_slot` integer
);
CREATE INDEX IF NOT EXISTS `idx_drep_delegator_active`
    ON `drep_delegator`(`drep_credential_tag`,`drep_credential`,`removed_slot`);
CREATE INDEX IF NOT EXISTS `idx_drep_delegator_rollback`
    ON `drep_delegator`(`added_slot`,`removed_slot`);
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_cred_epoch`
    ON `reward_stake_input`(`credential_tag`,`staking_key`,`epoch`);

CREATE UNIQUE INDEX IF NOT EXISTS `idx_reward_stake_input_span_cred_first`
    ON `reward_stake_input_span`(`credential_tag`,`staking_key`,`first_epoch`);
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_first`
    ON `reward_stake_input_span`(`first_epoch`);
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_last_pool_first`
    ON `reward_stake_input_span`(`last_epoch`,`pool_key_hash`,`first_epoch`);
CREATE INDEX IF NOT EXISTS `idx_reward_stake_input_span_pool_first_last`
    ON `reward_stake_input_span`(`pool_key_hash`,`first_epoch`,`last_epoch`);

CREATE TABLE `reward_account_output_slot` (
    `captured_slot` integer NOT NULL,
    `epoch` integer NOT NULL,
    PRIMARY KEY (`captured_slot`, `epoch`)
) WITHOUT ROWID;
