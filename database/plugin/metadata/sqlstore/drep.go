// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//nolint:gosec,rowserrcheck,sqlclosecheck // SQL INTEGER mappings preserve the unsigned domain API; cursors are explicitly closed before dependent queries.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/internal/drepquery"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
)

// recordDrepExpiry writes a DRep's activity and expiry epochs to
// drep_expiry_history at slot. A second write at the same slot replaces the
// first, which is the value in force from that slot on.
func recordDrepExpiry(
	ctx context.Context,
	db queryer,
	credentialTag uint8,
	credential []byte,
	slot uint64,
	lastActivityEpoch uint64,
	expiryEpoch uint64,
) error {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	activity, err := checkedInt64(lastActivityEpoch)
	if err != nil {
		return err
	}
	expiry, err := checkedInt64(expiryEpoch)
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `-- name: UpsertDrepExpiryHistory :exec
INSERT INTO drep_expiry_history (
    credential_tag, credential, added_slot, last_activity_epoch, expiry_epoch
) VALUES (?, ?, ?, ?, ?)
ON CONFLICT (credential_tag, credential, added_slot) DO UPDATE SET
    last_activity_epoch = excluded.last_activity_epoch,
    expiry_epoch = excluded.expiry_epoch`,
		credentialTag,
		credential,
		slotValue,
		activity,
		expiry,
	); err != nil {
		return fmt.Errorf("record drep expiry history: %w", err)
	}
	return nil
}

func (s *Store) CreateDrep(txn types.Txn, drep *models.Drep) error {
	if drep == nil {
		return errors.New("create drep: drep is nil")
	}
	params, err := drepParams(drep)
	if err != nil {
		return err
	}
	// Validated before the row is written, so a value the history cannot
	// hold fails the call instead of leaving a row without its history.
	for _, value := range []uint64{
		drep.AddedSlot,
		drep.LastActivityEpoch,
		drep.ExpiryEpoch,
	} {
		if _, err := checkedInt64(value); err != nil {
			return err
		}
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			id, err := s.operationalQueries(db).CreateDrep(
				ctx,
				sqlitequery.CreateDrepParams(params),
			)
			if err != nil {
				return fmt.Errorf("create drep: %w", err)
			}
			drep.ID = uint(id)
			drep.Active = params.Active.Bool
			return recordDrepExpiry(
				ctx,
				db,
				drep.CredentialTag,
				drep.Credential,
				drep.AddedSlot,
				drep.LastActivityEpoch,
				drep.ExpiryEpoch,
			)
		},
	)
}

func (s *Store) ImportDrep(
	drep *models.Drep,
	registration *models.RegistrationDrep,
	txn types.Txn,
) error {
	if drep == nil {
		return errors.New("import drep: drep is nil")
	}
	if registration == nil {
		return errors.New("import drep: registration is nil")
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			q := s.operationalQueries(db)
			params, err := drepParams(drep)
			if err != nil {
				return err
			}
			id, err := q.ImportDrep(
				ctx,
				sqlitequery.ImportDrepParams(params),
			)
			if err != nil {
				return fmt.Errorf("import drep: %w", err)
			}
			drep.ID = uint(id)
			drep.Active = params.Active.Bool
			if err := recordDrepExpiry(
				ctx,
				db,
				drep.CredentialTag,
				drep.Credential,
				drep.AddedSlot,
				drep.LastActivityEpoch,
				drep.ExpiryEpoch,
			); err != nil {
				return err
			}

			regParams, err := drepRegistrationParams(registration)
			if err != nil {
				return err
			}
			registrationID, err := q.ImportDrepRegistration(
				ctx,
				regParams,
			)
			if errors.Is(err, sql.ErrNoRows) {
				return insertImportedDrepDelegators(ctx, db, drep)
			}
			if err != nil {
				return fmt.Errorf("import drep registration: %w", err)
			}
			registration.ID = uint(registrationID)
			return insertImportedDrepDelegators(ctx, db, drep)
		},
	)
}

// drepStateAtSlot is one DRep's registration, anchor and expiry state at a
// slot, as derived from the certificate history and drep_expiry_history that
// survive at that slot.
type drepStateAtSlot struct {
	active     bool
	anchorURL  string
	anchorHash []byte
	// latestSlot is the slot of the certificate the state comes from, and
	// registrationSlot that of the registration in force.
	latestSlot       uint64
	registrationSlot uint64
	// hasExpiry is false when drep_expiry_history holds no row at or before
	// the slot, so lastActivity and expiry are unknown there.
	hasExpiry    bool
	lastActivity uint64
	expiry       uint64
}

// deriveDrepStateAtSlot derives a DRep's state at slot without writing
// anything. found is false when the DRep has no registration at or before
// slot. RestoreDrepStateAtSlot writes the result back on rollback;
// GetDrepsAtSlot answers queries at a past slot with it.
func deriveDrepStateAtSlot(
	ctx context.Context,
	db queryer,
	tag uint8,
	credential []byte,
	slot uint64,
) (drepStateAtSlot, bool, error) {
	var state drepStateAtSlot
	registration, found, err := latestDrepEvent(
		ctx,
		db,
		"registration_drep",
		"drep_credential",
		tag,
		credential,
		slot,
		true,
	)
	if err != nil || !found {
		return state, false, err
	}
	deregistration, hasDeregistration, err := latestDrepEvent(
		ctx,
		db,
		"deregistration_drep",
		"drep_credential",
		tag,
		credential,
		slot,
		false,
	)
	if err != nil {
		return state, false, err
	}
	update, hasUpdate, err := latestDrepEvent(
		ctx,
		db,
		"update_drep",
		"credential",
		tag,
		credential,
		slot,
		true,
	)
	if err != nil {
		return state, false, err
	}
	state.active = !hasDeregistration ||
		compareCertificatePosition(
			registration.position,
			deregistration.position,
		) > 0
	latest := registration
	if !state.active {
		latest = deregistration
		latest.anchorURL = ""
		latest.anchorHash = nil
	} else if hasUpdate &&
		compareCertificatePosition(
			update.position,
			latest.position,
		) > 0 {
		latest = update
	}
	state.anchorURL = latest.anchorURL
	state.anchorHash = latest.anchorHash
	state.latestSlot = latest.position.slot
	state.registrationSlot = registration.position.slot
	lastActivity, expiry, hasExpiry, err := latestDrepExpiry(
		ctx,
		db,
		tag,
		credential,
		slot,
	)
	if err != nil {
		return state, false, err
	}
	state.lastActivity = lastActivity
	state.expiry = expiry
	state.hasExpiry = hasExpiry
	return state, true, nil
}

// keepsCurrentExpiry reports whether a DRep whose row was last written at
// rowAddedSlot keeps its current activity and expiry at slot instead of the
// derived ones. With no expiry history at or before slot the value there is
// unknown: an imported registration (slot 0) or a row whose certificate state
// is not being rewound keeps what it has, and any other is left unset. On a
// database upgraded to v37 that covers every point before a DRep's seed row.
func (state drepStateAtSlot) keepsCurrentExpiry(
	rowAddedSlot uint64,
	slot uint64,
) bool {
	return !state.hasExpiry &&
		(state.registrationSlot == 0 || rowAddedSlot <= slot)
}

// latestDrepExpiry reads the drep_expiry_history row in force at slot.
func latestDrepExpiry(
	ctx context.Context,
	db queryer,
	tag uint8,
	credential []byte,
	slot uint64,
) (uint64, uint64, bool, error) {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return 0, 0, false, err
	}
	var activity, expiry int64
	err = db.QueryRowContext(ctx, `
SELECT last_activity_epoch, expiry_epoch
FROM drep_expiry_history
WHERE credential_tag = ? AND credential = ? AND added_slot <= ?
ORDER BY added_slot DESC, id DESC
LIMIT 1`,
		tag,
		credential,
		slotValue,
	).Scan(&activity, &expiry)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, fmt.Errorf("read drep expiry history: %w", err)
	}
	if activity < 0 || expiry < 0 {
		return 0, 0, false, fmt.Errorf(
			"read drep expiry history: negative epoch %d/%d",
			activity,
			expiry,
		)
	}
	return uint64(activity), uint64(expiry), true, nil
}

func (s *Store) RestoreDrepStateAtSlot(
	slot uint64,
	txn types.Txn,
) error {
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			if _, err := db.ExecContext(ctx, `
DELETE FROM drep_delegator WHERE added_slot > ?`, slot); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, `
UPDATE drep_delegator SET removed_slot = NULL
WHERE removed_slot > ?`, slot); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, `
DELETE FROM drep
WHERE added_slot > ?
  AND NOT EXISTS (
      SELECT 1 FROM registration_drep registration
      WHERE registration.credential_tag = drep.credential_tag
        AND registration.drep_credential = drep.credential
        AND registration.added_slot <= ?
  )`,
				slot,
				slot,
			); err != nil {
				return err
			}
			// Activity renews expiry without touching drep.added_slot, so
			// a DRep whose only change after slot is a vote is found
			// through its expiry history instead.
			rows, err := db.QueryContext(ctx, `
SELECT credential_tag, credential, added_slot, expiry_epoch,
       last_activity_epoch
FROM drep
WHERE added_slot > ?
   OR EXISTS (
       SELECT 1 FROM drep_expiry_history history
       WHERE history.credential_tag = drep.credential_tag
         AND history.credential = drep.credential
         AND history.added_slot > ?
   )`,
				slot,
				slot,
			)
			if err != nil {
				return err
			}
			type restoreRow struct {
				tag          uint8
				credential   []byte
				addedSlot    uint64
				expiry       uint64
				lastActivity uint64
			}
			items := []restoreRow{}
			for rows.Next() {
				var item restoreRow
				if err := rows.Scan(
					&item.tag,
					&item.credential,
					&item.addedSlot,
					&item.expiry,
					&item.lastActivity,
				); err != nil {
					rows.Close()
					return err
				}
				items = append(items, item)
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}
			for _, item := range items {
				state, found, err := deriveDrepStateAtSlot(
					ctx,
					db,
					item.tag,
					item.credential,
					slot,
				)
				if err != nil {
					return err
				}
				if !found {
					if item.addedSlot > slot {
						return fmt.Errorf(
							"DRep %x has no registration at or before slot %d",
							item.credential,
							slot,
						)
					}
					// A row the vote path recreated without a registration
					// (InsertDrepIfAbsent) and selected only for its expiry
					// history: nothing else of it is being rewound.
					if err := restoreDrepExpiryOnly(
						ctx,
						db,
						item.tag,
						item.credential,
						slot,
					); err != nil {
						return err
					}
					continue
				}
				if state.keepsCurrentExpiry(item.addedSlot, slot) {
					state.expiry = item.expiry
					state.lastActivity = item.lastActivity
				}
				if _, err := db.ExecContext(ctx, `
UPDATE drep
SET active = ?, anchor_url = ?, anchor_hash = ?, added_slot = ?,
    last_activity_epoch = ?, expiry_epoch = ?
WHERE credential_tag = ? AND credential = ?`,
					state.active,
					state.anchorURL,
					state.anchorHash,
					state.latestSlot,
					state.lastActivity,
					state.expiry,
					item.tag,
					item.credential,
				); err != nil {
					return err
				}
			}
			_, err = db.ExecContext(ctx, `
DELETE FROM drep_expiry_history WHERE added_slot > ?`,
				slot,
			)
			if err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, `
DELETE FROM drep_expiry_epoch_event WHERE added_slot > ?`, slot); err != nil {
				return err
			}
			return s.restoreDormantDRepEpochHistory(db, ctx, slot)
		},
	)
}

// restoreDrepExpiryOnly sets a DRep's activity and expiry to its latest
// drep_expiry_history row at or before slot, and leaves the row alone when it
// has none.
func restoreDrepExpiryOnly(
	ctx context.Context,
	db queryer,
	tag uint8,
	credential []byte,
	slot uint64,
) error {
	lastActivity, expiry, hasExpiry, err := latestDrepExpiry(
		ctx,
		db,
		tag,
		credential,
		slot,
	)
	if err != nil || !hasExpiry {
		return err
	}
	_, err = db.ExecContext(ctx, `
UPDATE drep SET last_activity_epoch = ?, expiry_epoch = ?
WHERE credential_tag = ? AND credential = ?`,
		lastActivity,
		expiry,
		tag,
		credential,
	)
	return err
}

type drepRestoreEvent struct {
	position   accountCertificatePosition
	anchorURL  string
	anchorHash []byte
}

func latestDrepEvent(
	ctx context.Context,
	db queryer,
	table string,
	credentialColumn string,
	tag uint8,
	credential []byte,
	slot uint64,
	hasAnchor bool,
) (drepRestoreEvent, bool, error) {
	anchorColumns := "'' AS anchor_url, NULL AS anchor_hash"
	if hasAnchor {
		anchorColumns = "COALESCE(event.anchor_url, ''), event.anchor_hash"
	}
	var event drepRestoreEvent
	err := db.QueryRowContext(ctx, `
SELECT event.added_slot, COALESCE(tx.block_index, 0),
       COALESCE(certs.cert_index, 0), `+anchorColumns+`
FROM `+table+` event
LEFT JOIN certs ON certs.id = event.certificate_id
LEFT JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
WHERE event.credential_tag = ? AND event.`+credentialColumn+` = ?
  AND event.added_slot <= ?
ORDER BY event.added_slot DESC, COALESCE(tx.block_index, 0) DESC,
         COALESCE(certs.cert_index, 0) DESC, event.id DESC
LIMIT 1`,
		tag,
		credential,
		slot,
	).Scan(
		&event.position.slot,
		&event.position.blockIndex,
		&event.position.certIndex,
		&event.anchorURL,
		&event.anchorHash,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return drepRestoreEvent{}, false, nil
	}
	return event, err == nil, err
}

func (s *Store) GetDrep(
	credential []byte,
	includeInactive bool,
	txn types.Txn,
) (*models.Drep, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	var row sqlitequery.Drep
	if includeInactive {
		row, err = q.GetDrepByHash(ctx, credential)
	} else {
		row, err = q.GetActiveDrepByHash(ctx, credential)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return drepFromSQLite(row), nil
}

func (s *Store) GetDrepByCredential(
	credentialTag uint8,
	credential []byte,
	includeInactive bool,
	txn types.Txn,
) (*models.Drep, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	params := sqlitequery.GetActiveDrepByCredentialParams{
		CredentialTag: int64(credentialTag),
		Credential:    credential,
	}
	var row sqlitequery.Drep
	if includeInactive {
		row, err = q.GetDrepByCredential(
			ctx,
			sqlitequery.GetDrepByCredentialParams(params),
		)
	} else {
		row, err = q.GetActiveDrepByCredential(
			ctx,
			params,
		)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return drepFromSQLite(row), nil
}

func (s *Store) GetActiveDreps(
	txn types.Txn,
) ([]*models.Drep, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	rows, err := q.GetActiveDreps(ctx)
	if err != nil {
		return nil, err
	}
	ret := make([]*models.Drep, len(rows))
	for i := range rows {
		ret[i] = drepFromSQLite(rows[i])
	}
	return ret, nil
}

// SetDrep updates all mutable registration state. It remains a concrete store
// helper because existing callers use it even though it is not part of the
// public MetadataStore interface.
func (s *Store) SetDrep(
	credentialTag uint8,
	credential []byte,
	slot uint64,
	url string,
	hash []byte,
	active bool,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	q := s.operationalQueries(db)
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return q.SetDrep(ctx, sqlitequery.SetDrepParams{
		CredentialTag: int64(credentialTag),
		Credential:    credential,
		AddedSlot:     validInt64(slotValue),
		AnchorUrl:     validString(url),
		AnchorHash:    hash,
		Active:        validBool(active),
	})
}

func (s *Store) InsertDrepIfAbsent(
	credentialTag uint8,
	credential []byte,
	slot uint64,
	url string,
	hash []byte,
	active bool,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	q := s.operationalQueries(db)
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return q.InsertDrepIfAbsent(
		ctx,
		sqlitequery.InsertDrepIfAbsentParams{
			CredentialTag: int64(credentialTag),
			Credential:    credential,
			AddedSlot:     validInt64(slotValue),
			AnchorUrl:     validString(url),
			AnchorHash:    hash,
			Active:        validBool(active),
		},
	)
}

func (s *Store) GetDRepDelegators(
	credentialTag uint8,
	credential []byte,
	txn types.Txn,
) ([]models.StakeCredentialRef, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	rows, err := q.GetDRepDelegators(
		ctx,
		sqlitequery.GetDRepDelegatorsParams{
			Drep:     credential,
			DrepType: validInt64(int64(credentialTag)),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("get drep delegators: %w", err)
	}
	ret := make([]models.StakeCredentialRef, len(rows))
	for i := range rows {
		ret[i] = models.NewStakeCredentialRef(
			uint8(rows[i].CredentialTag),
			rows[i].StakingKey,
		)
	}
	return ret, nil
}

// GetDRepVotingPower answers one DRep through GetDRepVotingPowerBatch, whose
// reads start from the DRep's delegators. A query that starts from utxo
// instead walks every live output to find the few the delegators hold.
func (s *Store) GetDRepVotingPower(
	credentialTag uint8,
	credential []byte,
	expiryEpoch uint64,
	txn types.Txn,
) (uint64, error) {
	ref := models.NewStakeCredentialRef(credentialTag, credential)
	byCredential, err := s.GetDRepVotingPowerBatch(
		[]models.StakeCredentialRef{ref}, expiryEpoch, txn,
	)
	if err != nil {
		return 0, err
	}
	return byCredential[ref.MapKey()], nil
}

func (s *Store) GetDRepVotingPowerBatch(
	credentials []models.StakeCredentialRef,
	expiryEpoch uint64,
	txn types.Txn,
) (map[string]uint64, error) {
	ret := make(map[string]uint64, len(credentials))
	if len(credentials) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// A hash listed twice would be totalled once per occurrence by the
	// chunked reads, which add each chunk's totals together.
	allHashes := make([][]byte, 0, len(credentials))
	requested := make(map[string]struct{}, len(credentials))
	seenHashes := make(map[string]struct{}, len(credentials))
	for i := range credentials {
		requested[credentials[i].MapKey()] = struct{}{}
		if _, ok := seenHashes[string(credentials[i].Key)]; ok {
			continue
		}
		seenHashes[string(credentials[i].Key)] = struct{}{}
		allHashes = append(allHashes, credentials[i].Key)
	}
	values := make([]any, len(allHashes))
	for i := range allHashes {
		values[i] = allHashes[i]
	}
	live, incomplete, err := s.drepVotingPowerFromLiveStake(
		ctx, db, "drep", values, expiryEpoch,
	)
	if err != nil {
		return nil, err
	}
	for key, stake := range live.byCredential {
		if _, ok := requested[key]; ok {
			ret[key] = stake
		}
	}
	var hashes [][]byte
	for _, hash := range allHashes {
		if _, ok := incomplete[string(hash)]; ok {
			hashes = append(hashes, hash)
		}
	}
	if len(hashes) > 0 && s.liveUtxo != nil {
		return nil, errLiveUtxoStakeIncomplete
	}
	// Each hash occurs in both the inner and outer IN list.
	chunkSize := s.dialect.ParameterLimit() / 2
	if expiryEpoch > 0 {
		chunkSize = (s.dialect.ParameterLimit() - 2) / 2
	}
	for start := 0; start < len(hashes); start += chunkSize {
		end := min(start+chunkSize, len(hashes))
		chunk := hashes[start:end]
		query := expandDrepCollectionQuery(
			drepquery.VotingPowerBatchSQL(s.dialect.Name(), expiryEpoch),
			len(chunk),
		)
		args := drepCollectionArgs(chunk, expiryEpoch)
		rows, err := db.QueryContext(
			ctx,
			s.dialect.Rebind(query),
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf("get drep voting power batch: %w", err)
		}
		for rows.Next() {
			var credential []byte
			var credentialTag int64
			var stake int64
			if err := rows.Scan(&credential, &credentialTag, &stake); err != nil {
				rows.Close()
				return nil, err
			}
			if credentialTag > 1 {
				continue
			}
			ref := models.NewStakeCredentialRef(
				uint8(credentialTag),
				credential,
			)
			if _, ok := requested[ref.MapKey()]; ok {
				ret[ref.MapKey()] = uint64(stake)
			}
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	byCredential, _, err := s.pendingDRepCreditsFor(
		ctx, db, expiryEpoch, "drep", values,
	)
	if err != nil {
		return nil, err
	}
	for key, amount := range byCredential {
		if _, ok := requested[key]; ok {
			ret[key] += amount
		}
	}
	probes := make(map[string]drepPresenceProbe, len(credentials))
	for i := range credentials {
		probes[credentials[i].MapKey()] = drepPresenceProbe{
			drepType: int64(credentials[i].Tag),
			drep:     credentials[i].Key,
		}
	}
	if err := keepDelegatedDReps(
		s, ctx, db, ret, probes, expiryEpoch,
	); err != nil {
		return nil, err
	}
	return ret, nil
}

func (s *Store) GetDRepVotingPowerByType(
	drepTypes []uint64,
	expiryEpoch uint64,
	txn types.Txn,
) (map[uint64]uint64, error) {
	ret := make(map[uint64]uint64, len(drepTypes))
	if len(drepTypes) == 0 {
		return ret, nil
	}
	if err := models.ValidatePredefinedDrepTypes(drepTypes); err != nil {
		return nil, err
	}
	// A type listed twice would be totalled once per occurrence by the
	// chunked reads, which add each chunk's totals together.
	drepTypes = slices.Compact(slices.Sorted(slices.Values(drepTypes)))
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	typeValues := make([]any, len(drepTypes))
	for i := range drepTypes {
		typeValues[i] = drepTypes[i]
	}
	live, incomplete, err := s.drepVotingPowerFromLiveStake(
		ctx, db, "drep_type", typeValues, expiryEpoch,
	)
	if err != nil {
		return nil, err
	}
	if len(incomplete) > 0 && s.liveUtxo != nil {
		return nil, errLiveUtxoStakeIncomplete
	}
	if len(incomplete) == 0 {
		for _, drepType := range drepTypes {
			if stake, ok := live.byType[drepType]; ok {
				ret[drepType] = stake
			}
		}
		return s.addPendingDRepTypeCredits(ctx, db, ret, drepTypes, expiryEpoch)
	}
	query := expandDrepCollectionQuery(
		drepquery.VotingPowerByTypeSQL(s.dialect.Name(), expiryEpoch),
		len(drepTypes),
	)
	args := drepCollectionArgs(drepTypes, expiryEpoch)
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(query),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("get drep voting power by type: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var drepType int64
		var stake int64
		if err := rows.Scan(&drepType, &stake); err != nil {
			return nil, err
		}
		ret[uint64(drepType)] = uint64(stake)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return s.addPendingDRepTypeCredits(ctx, db, ret, drepTypes, expiryEpoch)
}

func (s *Store) addPendingDRepTypeCredits(
	ctx context.Context,
	db queryer,
	ret map[uint64]uint64,
	drepTypes []uint64,
	expiryEpoch uint64,
) (map[uint64]uint64, error) {
	values := make([]any, len(drepTypes))
	for i := range drepTypes {
		values[i] = drepTypes[i]
	}
	_, byType, err := s.pendingDRepCreditsFor(
		ctx, db, expiryEpoch, "drep_type", values,
	)
	if err != nil {
		return nil, err
	}
	for _, drepType := range drepTypes {
		if amount := byType[drepType]; amount > 0 {
			ret[drepType] += amount
		}
	}
	probes := make(map[uint64]drepPresenceProbe, len(drepTypes))
	for _, drepType := range drepTypes {
		probes[drepType] = drepPresenceProbe{drepType: int64(drepType)}
	}
	if err := keepDelegatedDReps(
		s, ctx, db, ret, probes, expiryEpoch,
	); err != nil {
		return nil, err
	}
	return ret, nil
}

// drepPresenceProbe names a DRep to look for among the counted delegators:
// a credential DRep by its credential tag and hash, a predefined one by its
// type alone.
type drepPresenceProbe struct {
	drepType int64
	drep     []byte
}

// drepPresenceChunk bounds the probes in one statement. SQLite rejects a
// compound SELECT of more than 500 terms.
const drepPresenceChunk = 100

// keepDelegatedDReps makes each probed key present in ret exactly when an
// active account counted under the CIP-0163 gate expiryEpoch (zero for off)
// delegates to it, whatever its power. drep_voting_power keeps a row at zero
// after its last delegator leaves, a delegator holding no stake adds nothing
// to it, and pending credits or a stale row can leave power on a DRep nobody
// counted delegates to, so neither the row nor its power tells whether the
// DRep has a counted delegator; the ledger's DRep distribution lists one with
// only zero-stake delegators at 0 and omits one with none.
//
// Each probe is its own LIMIT 1 subquery, so the index seeks one counted
// delegator per DRep instead of visiting all of them; a tally asks for every
// active DRep. The unary plus on drep_type keeps SQLite on
// idx_account_drep_active_staking_key for a credential DRep; see the account
// index notes in DATABASE.md.
func keepDelegatedDReps[K comparable](
	s *Store,
	ctx context.Context,
	db queryer,
	ret map[K]uint64,
	probes map[K]drepPresenceProbe,
	expiryEpoch uint64,
) error {
	keys := make([]K, 0, len(probes))
	for key := range probes {
		keys = append(keys, key)
	}
	var gate string
	var gateArgs []any
	if expiryEpoch > 0 {
		expiry, err := checkedInt64(expiryEpoch)
		if err != nil {
			return err
		}
		gate = " AND (COALESCE(expiration_epoch, 0) = 0" +
			" OR expiration_epoch >= ?)"
		gateArgs = []any{expiry}
	}
	chunkSize := max(1, min(
		drepPresenceChunk, s.dialect.ParameterLimit()/(2+len(gateArgs)),
	))
	found := make(map[K]struct{}, len(keys))
	for start := 0; start < len(keys); start += chunkSize {
		chunk := keys[start:min(start+chunkSize, len(keys))]
		var query strings.Builder
		args := make([]any, 0, len(chunk)*(2+len(gateArgs)))
		for i, key := range chunk {
			probe := probes[key]
			if i > 0 {
				query.WriteString(" UNION ALL ")
			}
			fmt.Fprintf(&query,
				"SELECT %d AS probe FROM (SELECT 1 AS hit FROM account"+
					" WHERE active = TRUE", i)
			if probe.drep != nil {
				query.WriteString(" AND +drep_type = ? AND drep = ?")
				args = append(args, probe.drepType, probe.drep)
			} else {
				query.WriteString(" AND drep_type = ?")
				args = append(args, probe.drepType)
			}
			query.WriteString(gate)
			args = append(args, gateArgs...)
			fmt.Fprintf(&query, " LIMIT 1) AS p%d", i)
		}
		rows, err := db.QueryContext(
			ctx, s.dialect.Rebind(query.String()), args...,
		)
		if err != nil {
			return fmt.Errorf("get delegated dreps: %w", err)
		}
		for rows.Next() {
			var index int
			if err := rows.Scan(&index); err != nil {
				rows.Close()
				return err
			}
			if index < 0 || index >= len(chunk) {
				rows.Close()
				return fmt.Errorf("delegated drep probe %d out of range", index)
			}
			found[chunk[index]] = struct{}{}
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	for _, key := range keys {
		if _, ok := found[key]; ok {
			ret[key] += 0
		} else {
			delete(ret, key)
		}
	}
	return nil
}

type drepLiveStakeTotals struct {
	byCredential map[string]uint64
	byType       map[uint64]uint64
}

// drepVotingPowerFromLiveStake totals DRep voting power from each delegator's
// reward_live_stake UTxO total and its account reward, the same sum the
// UTxO-scanning query computes, over the delegators the CIP-0163 gate
// expiryEpoch (zero for off) leaves counted. A DRep with a counted delegator
// that has no current reward_live_stake row is returned in incomplete, keyed
// by the filterCol value, and its power must come from the UTxO-scanning
// query instead.
//
// It reads drep_voting_power, which every writer of account and
// reward_live_stake keeps equal to those sums over all active delegators (see
// drep_power.go), less the drep_expiring_power rows of the delegators expired
// at expiryEpoch: those whose expiration_epoch is nonzero and below it. Each
// DRep costs one primary-key lookup and a range of its expired epochs however
// many delegators it has.
func (s *Store) drepVotingPowerFromLiveStake(
	ctx context.Context,
	db queryer,
	filterCol string,
	values []any,
	expiryEpoch uint64,
) (*drepLiveStakeTotals, map[string]struct{}, error) {
	type row struct {
		drep           []byte
		power, missing int64
	}
	rows := make(map[drepPowerKey]*row)
	read := func(table, extra string, extraArgs []any, sign int64) error {
		chunkSize := max(1, s.dialect.ParameterLimit()-len(extraArgs))
		for start := 0; start < len(values); start += chunkSize {
			end := min(start+chunkSize, len(values))
			where := "drep_type IN (" + bindPlaceholders(end-start) + ")"
			if filterCol == "drep" {
				where = "drep_type IN (0, 1) AND drep IN (" +
					bindPlaceholders(end-start) + ")"
			}
			args := append(append([]any{}, values[start:end]...), extraArgs...)
			result, err := db.QueryContext(ctx, s.dialect.Rebind(
				"SELECT drep_type, drep, SUM(power), SUM(missing) FROM "+table+
					" WHERE "+where+extra+" GROUP BY drep_type, drep",
			), args...)
			if err != nil {
				return fmt.Errorf("get maintained drep voting power: %w", err)
			}
			for result.Next() {
				var drep []byte
				var drepType, power, missing int64
				if err := result.Scan(&drepType, &drep, &power, &missing); err != nil {
					result.Close()
					return err
				}
				key := drepPowerKey{typ: drepType, drep: string(drep)}
				r := rows[key]
				if r == nil {
					r = &row{drep: drep}
					rows[key] = r
				}
				r.power += sign * power
				r.missing += sign * missing
			}
			if err := result.Close(); err != nil {
				return err
			}
			if err := result.Err(); err != nil {
				return err
			}
		}
		return nil
	}
	if err := read("drep_voting_power", "", nil, 1); err != nil {
		return nil, nil, err
	}
	if expiryEpoch > 1 {
		expiry, err := checkedInt64(expiryEpoch)
		if err != nil {
			return nil, nil, err
		}
		if err := read(
			"drep_expiring_power", " AND expiration_epoch < ?", []any{expiry}, -1,
		); err != nil {
			return nil, nil, err
		}
	}
	totals := &drepLiveStakeTotals{
		byCredential: make(map[string]uint64),
		byType:       make(map[uint64]uint64),
	}
	incomplete := make(map[string]struct{})
	for key, r := range rows {
		if r.power < 0 || r.missing < 0 {
			return nil, nil, fmt.Errorf(
				"invalid maintained drep voting power type %d: power %d missing %d",
				key.typ, r.power, r.missing,
			)
		}
		if r.missing > 0 {
			if filterCol == "drep_type" {
				incomplete[strconv.FormatInt(key.typ, 10)] = struct{}{}
			} else {
				incomplete[key.drep] = struct{}{}
			}
			continue
		}
		if key.typ <= 1 {
			totals.byCredential[models.NewStakeCredentialRef(
				uint8(key.typ), r.drep, //nolint:gosec
			).MapKey()] += uint64(r.power) //nolint:gosec
		}
		totals.byType[uint64(key.typ)] += uint64(r.power) //nolint:gosec
	}
	return totals, incomplete, nil
}

func (s *Store) UpdateDRepActivity(
	credentialTag uint8,
	credential []byte,
	activityEpoch uint64,
	inactivityPeriod uint64,
	slot uint64,
	txn types.Txn,
) error {
	// Existence is checked explicitly rather than inferred from the UPDATE's
	// own affected-rows count: go-sql-driver/mysql reports the number of
	// rows a plain UPDATE actually *changed*, not the number the WHERE
	// clause *matched*, unless the connection sets the MySQL-specific
	// CLIENT_FOUND_ROWS capability flag (which sqlite3/lib/pq don't need --
	// both always report rows matched). A DRep voting again in the same
	// epoch with the same resulting activity/expiry epoch is exactly the
	// shape that trips this: the WHERE clause matches a real row, but
	// nothing actually changes value, so MySQL's default semantics report
	// affected == 0 -- indistinguishable, without this check, from the row
	// genuinely not existing. This pre-check makes the not-found decision
	// dialect-neutral instead of setting a connection-wide MySQL flag,
	// which would also change affected-rows semantics for every other
	// caller sharing that connection (several elsewhere in this package
	// rely on the *current* semantics -- see EnsureOffchainMetadataPointers
	// in offchain_metadata.go, which would silently over-count duplicates
	// as newly created rows under CLIENT_FOUND_ROWS).
	//
	// Every value is validated before the first write, and the row and its
	// drep_expiry_history entry commit together: a row renewed without the
	// matching history entry would leave reads at an older point and
	// rollback without the event that explains the live expiry.
	activity, err := checkedInt64(activityEpoch)
	if err != nil {
		return err
	}
	if inactivityPeriod > math.MaxUint64-activityEpoch {
		return fmt.Errorf(
			"drep expiry epoch overflows uint64: %d + %d",
			activityEpoch,
			inactivityPeriod,
		)
	}
	expiry, err := checkedInt64(activityEpoch + inactivityPeriod)
	if err != nil {
		return err
	}
	if _, err := checkedInt64(slot); err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			q := s.operationalQueries(db)
			_, err := q.GetDrepByCredential(
				ctx,
				sqlitequery.GetDrepByCredentialParams{
					CredentialTag: int64(credentialTag),
					Credential:    credential,
				},
			)
			if errors.Is(err, sql.ErrNoRows) {
				return models.ErrDrepActivityNotUpdated
			}
			if err != nil {
				return fmt.Errorf(
					"check drep exists before activity update: %w",
					err,
				)
			}
			if _, err := q.UpdateDRepActivity(
				ctx,
				sqlitequery.UpdateDRepActivityParams{
					LastActivityEpoch: validInt64(activity),
					ExpiryEpoch:       validInt64(expiry),
					CredentialTag:     int64(credentialTag),
					Credential:        credential,
				},
			); err != nil {
				return fmt.Errorf("update drep activity: %w", err)
			}
			return recordDrepExpiry(
				ctx,
				db,
				credentialTag,
				credential,
				slot,
				activityEpoch,
				activityEpoch+inactivityPeriod,
			)
		},
	)
}

func (s *Store) GetExpiredDReps(
	epoch uint64,
	txn types.Txn,
) ([]*models.Drep, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	epochValue, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	rows, err := q.GetExpiredDReps(
		ctx,
		validInt64(epochValue),
	)
	if err != nil {
		return nil, fmt.Errorf("get expired dreps: %w", err)
	}
	ret := make([]*models.Drep, len(rows))
	for i := range rows {
		ret[i] = drepFromSQLite(rows[i])
	}
	return ret, nil
}

// GetDrepRetirementSlot implements
// metadata.MetadataStore.GetDrepRetirementSlot.
func (s *Store) GetDrepRetirementSlot(
	credentialTag uint8,
	credential []byte,
	txn types.Txn,
) (uint64, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	// latestDrepEvent binds the slot as a signed integer, so MaxInt64 is the
	// largest bound every dialect accepts.
	deregistration, found, err := latestDrepEvent(
		ctx, db, "deregistration_drep", "drep_credential",
		credentialTag, credential, math.MaxInt64, false,
	)
	if err != nil || !found {
		return 0, false, err
	}
	registration, registered, err := latestDrepEvent(
		ctx, db, "registration_drep", "drep_credential",
		credentialTag, credential, math.MaxInt64, true,
	)
	if err != nil {
		return 0, false, err
	}
	if registered && compareCertificatePosition(
		deregistration.position, registration.position,
	) <= 0 {
		return 0, false, nil
	}
	return deregistration.position.slot, true, nil
}

func (s *Store) GetDrepLastRegistrationSlot(
	credentialTag uint8,
	credential []byte,
	txn types.Txn,
) (uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	q := s.operationalQueries(db)
	slot, err := q.GetDrepLastRegistrationSlot(
		ctx,
		sqlitequery.GetDrepLastRegistrationSlotParams{
			CredentialTag:  int64(credentialTag),
			DrepCredential: credential,
		},
	)
	if err != nil {
		return 0, fmt.Errorf("get drep last registration slot: %w", err)
	}
	return uint64(slot), nil
}

func (s *Store) GetDrepLastRegistrationDeposit(
	credentialTag uint8,
	credential []byte,
	txn types.Txn,
) (*uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	raw, err := q.GetDrepLastRegistrationDeposit(
		ctx,
		sqlitequery.GetDrepLastRegistrationDepositParams{
			CredentialTag:  int64(credentialTag),
			DrepCredential: credential,
		},
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get drep last registration deposit: %w", err)
	}
	if !raw.Valid {
		return nil, nil
	}
	deposit, err := parseUint64("drep last registration deposit", raw.String)
	if err != nil {
		return nil, err
	}
	return &deposit, nil
}

// GetDrepLastCertificateAnchors implements
// metadata.MetadataStore.GetDrepLastCertificateAnchors.
func (s *Store) GetDrepLastCertificateAnchors(
	credentials []models.StakeCredentialRef,
	txn types.Txn,
) (map[string]models.DrepCertificateAnchor, error) {
	ret := make(map[string]models.DrepCertificateAnchor, len(credentials))
	if len(credentials) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	wanted := make(map[string]struct{}, len(credentials))
	unique := make([][]byte, 0, len(credentials))
	seen := make(map[string]struct{}, len(credentials))
	for _, ref := range credentials {
		wanted[ref.MapKey()] = struct{}{}
		if _, ok := seen[string(ref.Key)]; ok {
			continue
		}
		seen[string(ref.Key)] = struct{}{}
		unique = append(unique, ref.Key)
	}
	// Each credential is bound once per certificate table.
	chunkSize := max(1, s.dialect.ParameterLimit()/2)
	for start := 0; start < len(unique); start += chunkSize {
		chunk := unique[start:min(start+chunkSize, len(unique))]
		args := make([]any, 0, 2*len(chunk))
		for _, credential := range chunk {
			args = append(args, credential)
		}
		for _, credential := range chunk {
			args = append(args, credential)
		}
		placeholders := bindPlaceholders(len(chunk))
		// The order matches latestDrepEvent's, and on an equal chain
		// position a registration wins over an update, as in
		// deriveDrepStateAtSlot.
		rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
WITH events AS (
    SELECT event.credential_tag, event.drep_credential AS credential,
           COALESCE(event.anchor_url, '') AS anchor_url, event.anchor_hash,
           event.added_slot, COALESCE(tx.block_index, 0) AS block_index,
           COALESCE(certs.cert_index, 0) AS cert_index, 0 AS kind,
           event.id AS event_id
    FROM registration_drep event
    LEFT JOIN certs ON certs.id = event.certificate_id
    LEFT JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
    WHERE event.drep_credential IN (`+placeholders+`)
    UNION ALL
    SELECT event.credential_tag, event.credential,
           COALESCE(event.anchor_url, ''), event.anchor_hash,
           event.added_slot, COALESCE(tx.block_index, 0),
           COALESCE(certs.cert_index, 0), 1, event.id
    FROM update_drep event
    LEFT JOIN certs ON certs.id = event.certificate_id
    LEFT JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
    WHERE event.credential IN (`+placeholders+`)
),
ranked AS (
    SELECT credential_tag, credential, anchor_url, anchor_hash,
           ROW_NUMBER() OVER (
               PARTITION BY credential_tag, credential
               ORDER BY added_slot DESC, block_index DESC, cert_index DESC,
                        kind ASC, event_id DESC
           ) AS rn
    FROM events
)
SELECT credential_tag, credential, anchor_url, anchor_hash
FROM ranked WHERE rn = 1`), args...)
		if err != nil {
			return nil, fmt.Errorf(
				"get drep last certificate anchors: %w", err,
			)
		}
		for rows.Next() {
			var (
				tag    int64
				cred   []byte
				anchor models.DrepCertificateAnchor
			)
			if err := rows.Scan(
				&tag, &cred, &anchor.URL, &anchor.Hash,
			); err != nil {
				rows.Close()
				return nil, err
			}
			if tag < 0 || tag > math.MaxUint8 {
				rows.Close()
				return nil, fmt.Errorf("invalid drep credential tag %d", tag)
			}
			key := models.NewStakeCredentialRef(uint8(tag), cred).MapKey()
			if _, ok := wanted[key]; ok {
				ret[key] = anchor
			}
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

func (s *Store) GetDreps(
	txn types.Txn,
) ([]models.DrepListRow, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	const query = `
WITH first_seen AS (
    SELECT cred, tag, MIN(slot) AS slot FROM (
        SELECT drep_credential AS cred, credential_tag AS tag,
               MIN(added_slot) AS slot
        FROM registration_drep GROUP BY drep_credential, credential_tag
        UNION ALL SELECT credential, credential_tag, MIN(added_slot)
        FROM update_drep GROUP BY credential, credential_tag
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM vote_delegation WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM stake_vote_delegation
        WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM vote_registration_delegation
        WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM stake_vote_registration_delegation
        WHERE drep_type <= 1 GROUP BY drep, drep_type
    ) u GROUP BY cred, tag
),
last_reg AS (
    SELECT drep_credential AS cred, credential_tag AS tag,
           MAX(added_slot) AS slot
    FROM registration_drep
    WHERE certificate_id IS NOT NULL AND certificate_id != 0
    GROUP BY drep_credential, credential_tag
)
SELECT drep.anchor_url, drep.credential, drep.anchor_hash, drep.id,
       drep.added_slot, drep.credential_tag, drep.last_activity_epoch,
       drep.expiry_epoch, drep.active,
       COALESCE(first_seen.slot, drep.added_slot) AS first_seen_slot,
       COALESCE(last_reg.slot, 0) AS last_registration_slot
FROM drep
LEFT JOIN first_seen
  ON first_seen.cred = drep.credential
 AND first_seen.tag = drep.credential_tag
LEFT JOIN last_reg
  ON last_reg.cred = drep.credential
 AND last_reg.tag = drep.credential_tag
ORDER BY COALESCE(first_seen.slot, drep.added_slot), drep.id`
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("get dreps: %w", err)
	}
	defer rows.Close()
	ret := []models.DrepListRow{}
	for rows.Next() {
		var row sqlitequery.Drep
		var firstSeen int64
		var lastRegistration int64
		if err := rows.Scan(
			&row.AnchorUrl,
			&row.Credential,
			&row.AnchorHash,
			&row.ID,
			&row.AddedSlot,
			&row.CredentialTag,
			&row.LastActivityEpoch,
			&row.ExpiryEpoch,
			&row.Active,
			&firstSeen,
			&lastRegistration,
		); err != nil {
			return nil, err
		}
		drep := drepFromSQLite(row)
		ret = append(ret, models.DrepListRow{
			AnchorURL:            drep.AnchorURL,
			Credential:           drep.Credential,
			AnchorHash:           drep.AnchorHash,
			ID:                   drep.ID,
			AddedSlot:            drep.AddedSlot,
			CredentialTag:        drep.CredentialTag,
			LastActivityEpoch:    drep.LastActivityEpoch,
			ExpiryEpoch:          drep.ExpiryEpoch,
			Active:               drep.Active,
			FirstSeenSlot:        uint64(firstSeen),
			LastRegistrationSlot: uint64(lastRegistration),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ret, nil
}

// drepPageCTEs lists every DRep and classifies it as retired or expired; its
// four arguments are the current epoch, whether the inactivity period is
// known, the period, and the current epoch again. Each row's registration
// epoch is the newest epoch starting at or before the registration, read by
// seeking idx_epoch_start_slot: MAX(epoch_id) over the same range walks the
// epoch table once per DRep, and the list builds every DRep before LIMIT.
//
// A credential that was delegated to but never registered is listed too,
// flagged unregistered: Blockfrost lists every DRep credential seen on chain.
// Expiry is the ledger's expiry_epoch, which dormant epochs extend; only a row
// without one derives it from last activity plus drep_activity. A retired
// DRep's added_slot is its retirement, which Blockfrost counts as activity.
const drepPageCTEs = `
WITH first_seen AS (
    SELECT cred, tag, MIN(slot) AS slot FROM (
        SELECT drep_credential AS cred, credential_tag AS tag,
               MIN(added_slot) AS slot
        FROM registration_drep GROUP BY drep_credential, credential_tag
        UNION ALL SELECT credential, credential_tag, MIN(added_slot)
        FROM update_drep GROUP BY credential, credential_tag
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM vote_delegation WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM stake_vote_delegation
        WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM vote_registration_delegation
        WHERE drep_type <= 1 GROUP BY drep, drep_type
        UNION ALL SELECT drep, drep_type, MIN(added_slot)
        FROM stake_vote_registration_delegation
        WHERE drep_type <= 1 GROUP BY drep, drep_type
    ) u GROUP BY cred, tag
),
last_reg AS (
    SELECT drep_credential AS cred, credential_tag AS tag,
           MAX(added_slot) AS slot
    FROM registration_drep
    WHERE certificate_id IS NOT NULL AND certificate_id != 0
    GROUP BY drep_credential, credential_tag
),
last_dereg AS (
    SELECT drep_credential AS cred, credential_tag AS tag,
           MAX(added_slot) AS slot
    FROM deregistration_drep
    GROUP BY drep_credential, credential_tag
),
special_seen AS (
    SELECT drep_type, MIN(slot) AS slot FROM (
        SELECT drep_type, MIN(added_slot) AS slot
        FROM vote_delegation WHERE drep_type >= 2 GROUP BY drep_type
        UNION ALL SELECT drep_type, MIN(added_slot)
        FROM stake_vote_delegation WHERE drep_type >= 2 GROUP BY drep_type
        UNION ALL SELECT drep_type, MIN(added_slot)
        FROM vote_registration_delegation WHERE drep_type >= 2 GROUP BY drep_type
        UNION ALL SELECT drep_type, MIN(added_slot)
        FROM stake_vote_registration_delegation
        WHERE drep_type >= 2 GROUP BY drep_type
    ) u GROUP BY drep_type
),
listed AS (
    SELECT COALESCE(drep.anchor_url, '') anchor_url,
           drep.credential, drep.anchor_hash, drep.id,
           drep.added_slot, drep.credential_tag,
           drep.last_activity_epoch, drep.expiry_epoch, drep.active,
           COALESCE(first_seen.slot, drep.added_slot) first_seen_slot,
           COALESCE(last_reg.slot, 0) last_registration_slot,
           COALESCE((SELECT epoch_id FROM epoch
                     WHERE start_slot <= COALESCE(NULLIF(last_reg.slot, 0), drep.added_slot)
                     ORDER BY start_slot DESC, epoch_id DESC LIMIT 1), 0)
               registration_epoch,
           -- Only a deregistration certificate that follows the last
           -- registration retired the DRep; a row made inactive without
           -- one (catch-up reconciliation) has no retirement epoch.
           CASE WHEN drep.active OR last_dereg.slot IS NULL
                     OR last_dereg.slot < COALESCE(last_reg.slot, 0) THEN 0
                ELSE COALESCE((SELECT epoch_id FROM epoch
                               WHERE start_slot <= last_dereg.slot
                               ORDER BY start_slot DESC, epoch_id DESC
                               LIMIT 1), 0)
           END retirement_epoch,
           FALSE unregistered,
           -- A typed NULL: Postgres resolves the UNION's column types
           -- branch by branch, and two bare NULLs become text, which the
           -- predefined rows' integer drep_type cannot follow.
           CASE WHEN FALSE THEN drep.credential_tag END predefined
    FROM drep
    LEFT JOIN first_seen
      ON first_seen.cred = drep.credential
     AND first_seen.tag = drep.credential_tag
    LEFT JOIN last_reg
      ON last_reg.cred = drep.credential
     AND last_reg.tag = drep.credential_tag
    LEFT JOIN last_dereg
      ON last_dereg.cred = drep.credential
     AND last_dereg.tag = drep.credential_tag
    UNION ALL
    SELECT '', first_seen.cred, NULL, 0, first_seen.slot, first_seen.tag,
           0, 0, TRUE, first_seen.slot, 0, 0, 0, TRUE,
           CASE WHEN FALSE THEN first_seen.tag END
    FROM first_seen
    WHERE NOT EXISTS (
        SELECT 1 FROM drep
        WHERE drep.credential = first_seen.cred
          AND drep.credential_tag = first_seen.tag
    )
    UNION ALL
    SELECT '', NULL, NULL, 0, 0, 0, 0, 0, TRUE,
           slot, 0, 0, 0, FALSE, drep_type
    FROM special_seen
),
classified AS (
    SELECT *, NOT active retired,
           CASE
             WHEN predefined IS NOT NULL THEN FALSE
             WHEN unregistered THEN FALSE
             WHEN NOT active THEN FALSE
             WHEN expiry_epoch > 0 THEN expiry_epoch < ?
             WHEN ? THEN COALESCE(NULLIF(last_activity_epoch, 0), registration_epoch) + ? < ?
             ELSE FALSE
           END expired
    FROM listed
) `

func (s *Store) GetDrepsPage(
	page models.DrepListPageQuery,
	txn types.Txn,
) ([]models.DrepListRow, int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	if page.Limit < 1 || page.Offset < 0 {
		return []models.DrepListRow{}, 0, nil
	}
	currentEpoch, err := checkedInt64(page.CurrentEpoch)
	if err != nil {
		return nil, 0, err
	}
	inactivity, err := checkedInt64(page.InactivityPeriod)
	if err != nil {
		return nil, 0, err
	}

	ctes := drepPageCTEs
	baseArgs := []any{
		currentEpoch,
		page.InactivityKnown,
		inactivity,
		currentEpoch,
	}
	var whereArgs []any
	where := " WHERE 1 = 1"
	if page.Retired != nil {
		where += " AND retired = ?"
		whereArgs = append(whereArgs, *page.Retired)
	}
	if page.Expired != nil {
		where += " AND expired = ?"
		whereArgs = append(whereArgs, *page.Expired)
	}
	countCTEs := ctes
	amountSelect := ", 0 amount"
	var amountArgs, adjustmentArgs []any
	// Unregistered rows share id 0 and a NULL predefined, so the credential
	// breaks their ties; without it pages may repeat or skip a credential.
	order := " ORDER BY first_seen_slot, id, predefined, credential_tag, credential"
	if page.Descending {
		order = " ORDER BY first_seen_slot DESC, id DESC, predefined DESC," +
			" credential_tag DESC, credential DESC"
	}
	if page.OrderByAmount {
		cast := s.pendingCreditCastType()
		// Pending credits are totalled once per credential and joined:
		// pendingRewardCreditSubquery per account probes each delegator's
		// whole reward history, and the list reads every delegator.
		ctes += `,
pending_credit AS (
    SELECT credential_tag, staking_key,
           SUM(CAST(amount AS ` + cast + `)) amount
    FROM (` + s.pendingRewardCreditRowsSQL() + `) pending_rows
    GROUP BY credential_tag, staking_key
),
account_power AS (
    SELECT account_power_source.drep credential,
           account_power_source.drep_type credential_tag,
           SUM(CASE WHEN reward_live_stake.id IS NOT NULL
                    THEN CAST(reward_live_stake.utxo_stake AS ` + cast + `)
                    ELSE (SELECT COALESCE(SUM(CAST(fallback_utxo.amount AS ` + cast + `)), 0)
                          FROM utxo fallback_utxo
                          WHERE fallback_utxo.credential_tag = account_power_source.credential_tag
                            AND fallback_utxo.staking_key_id = (
                                SELECT id FROM credential
                                WHERE hash = account_power_source.staking_key)
                            AND ` + liveUtxoOf("fallback_utxo.id") + `)
               END
               + COALESCE(CAST(account_power_source.reward AS ` + cast + `), 0)
               + COALESCE(pending_credit.amount, 0)) amount
    FROM account account_power_source
    LEFT JOIN reward_live_stake
      ON reward_live_stake.credential_tag = account_power_source.credential_tag
     AND reward_live_stake.staking_key = account_power_source.staking_key
     AND reward_live_stake.calculation_version = ?
    LEFT JOIN pending_credit
      ON pending_credit.credential_tag = account_power_source.credential_tag
     AND pending_credit.staking_key = account_power_source.staking_key
    WHERE account_power_source.active = TRUE
      AND ((account_power_source.drep_type IN (0, 1)
            AND account_power_source.drep IS NOT NULL)
           OR account_power_source.drep_type IN (2, 3))
    GROUP BY account_power_source.drep, account_power_source.drep_type
),
power_adjustments AS (
    SELECT credential, credential_tag, expiry_epoch predefined,
           last_activity_epoch amount FROM drep WHERE FALSE`
		amountArgs = append(amountArgs, models.RewardStakeCalculationVersion)
		for _, adjustment := range page.PowerAdjustments {
			amount, err := checkedInt64(adjustment.Amount)
			if err != nil {
				return nil, 0, fmt.Errorf("DRep power adjustment: %w", err)
			}
			var predefined any
			if adjustment.Predefined != nil {
				value, err := checkedInt64(*adjustment.Predefined)
				if err != nil {
					return nil, 0, fmt.Errorf("predefined DRep type: %w", err)
				}
				predefined = value
			}
			adjustmentArgs = append(adjustmentArgs, adjustment.Credential,
				adjustment.CredentialTag, predefined, amount)
		}
		ctes += strings.Repeat(
			" UNION ALL SELECT ? credential, ? credential_tag, ? predefined, ? amount",
			len(page.PowerAdjustments),
		)
		ctes += `),
ranked AS (
    SELECT classified.*,
           CASE WHEN classified.unregistered THEN 0
                ELSE COALESCE(account_power.amount, predefined_power.amount, 0)
                       + COALESCE(SUM(power_adjustments.amount), 0)
           END amount
    FROM classified
    -- Two equality joins rather than one OR join: an OR of the two
    -- shapes cannot be answered from an index, so every DRep would
    -- scan every account_power row.
    LEFT JOIN account_power
      ON classified.predefined IS NULL
     AND account_power.credential = classified.credential
     AND account_power.credential_tag = classified.credential_tag
    LEFT JOIN account_power predefined_power
      ON classified.predefined IS NOT NULL
     AND predefined_power.credential_tag = classified.predefined
    LEFT JOIN power_adjustments
      ON (classified.predefined IS NULL
          AND power_adjustments.predefined IS NULL
          AND power_adjustments.credential = classified.credential
          AND power_adjustments.credential_tag = classified.credential_tag)
      OR (classified.predefined IS NOT NULL
          AND power_adjustments.predefined = classified.predefined)
    GROUP BY classified.anchor_url, classified.credential,
             classified.anchor_hash, classified.id, classified.added_slot,
             classified.credential_tag, classified.last_activity_epoch,
             classified.expiry_epoch, classified.active,
             classified.first_seen_slot, classified.last_registration_slot,
             classified.registration_epoch,
             classified.retirement_epoch, classified.unregistered,
             classified.predefined,
             classified.retired, classified.expired,
             account_power.amount, predefined_power.amount
) `
		amountSelect = ", amount"
		order = " ORDER BY amount, first_seen_slot, id, predefined," +
			" credential_tag, credential"
		if page.Descending {
			order = " ORDER BY amount DESC, first_seen_slot, id, predefined," +
				" credential_tag, credential"
		}
	}

	pageArgs := append([]any{}, baseArgs...)
	pageArgs = append(pageArgs, amountArgs...)
	pageArgs = append(pageArgs, adjustmentArgs...)
	pageArgs = append(pageArgs, whereArgs...)
	pageArgs = append(pageArgs, page.Limit, page.Offset)
	from := "classified"
	if page.OrderByAmount {
		from = "ranked"
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(ctes+`
SELECT anchor_url, credential, anchor_hash, id, added_slot,
       credential_tag, last_activity_epoch, expiry_epoch, active,
       first_seen_slot, last_registration_slot, registration_epoch,
       retirement_epoch, unregistered, predefined`+amountSelect+`, COUNT(*) OVER () total_count
FROM `+from+where+order+" LIMIT ? OFFSET ?"),
		pageArgs...,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get DRep page: %w", err)
	}
	defer rows.Close()
	ret := make([]models.DrepListRow, 0, min(page.Limit, 1024))
	var total int
	for rows.Next() {
		var (
			row        models.DrepListRow
			predefined sql.NullInt64
			amount     int64
		)
		if err := rows.Scan(
			&row.AnchorURL,
			&row.Credential,
			&row.AnchorHash,
			&row.ID,
			&row.AddedSlot,
			&row.CredentialTag,
			&row.LastActivityEpoch,
			&row.ExpiryEpoch,
			&row.Active,
			&row.FirstSeenSlot,
			&row.LastRegistrationSlot,
			&row.RegistrationEpoch,
			&row.RetirementEpoch,
			&row.Unregistered,
			&predefined,
			&amount,
			&total,
		); err != nil {
			return nil, 0, err
		}
		if amount < 0 {
			return nil, 0, fmt.Errorf("negative DRep voting power %d", amount)
		}
		row.Amount = uint64(amount)
		if predefined.Valid {
			value := uint64(predefined.Int64)
			row.Predefined = &value
		}
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if len(ret) > 0 || page.Offset == 0 {
		// An empty first page means nothing matched, so total stays 0.
		return ret, total, nil
	}
	// A page past the end carries no row to read the window total from.
	if err := rows.Close(); err != nil {
		return nil, 0, err
	}
	if err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(countCTEs+" SELECT COUNT(*) FROM classified"+where),
		append(append([]any{}, baseArgs...), whereArgs...)...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count DRep list: %w", err)
	}
	return ret, total, nil
}

func (s *Store) GetPredefinedDrepFirstSeenSlots(
	txn types.Txn,
) (map[uint64]uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	const query = `
SELECT drep_type, MIN(slot) AS slot FROM (
    SELECT drep_type, MIN(added_slot) AS slot
    FROM vote_delegation WHERE drep_type >= 2 GROUP BY drep_type
    UNION ALL SELECT drep_type, MIN(added_slot)
    FROM stake_vote_delegation WHERE drep_type >= 2 GROUP BY drep_type
    UNION ALL SELECT drep_type, MIN(added_slot)
    FROM vote_registration_delegation WHERE drep_type >= 2 GROUP BY drep_type
    UNION ALL SELECT drep_type, MIN(added_slot)
    FROM stake_vote_registration_delegation
    WHERE drep_type >= 2 GROUP BY drep_type
) u GROUP BY drep_type`
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("get predefined drep first seen slots: %w", err)
	}
	defer rows.Close()
	ret := make(map[uint64]uint64)
	for rows.Next() {
		var drepType int64
		var slot int64
		if err := rows.Scan(&drepType, &slot); err != nil {
			return nil, err
		}
		ret[uint64(drepType)] = uint64(slot)
	}
	return ret, rows.Err()
}

// IsDrepDelegationTarget reports whether any vote-delegation certificate
// names the credential as its DRep. Each probe seeks the table's drep index.
func (s *Store) IsDrepDelegationTarget(
	credentialTag uint8,
	credential []byte,
	txn types.Txn,
) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	const query = `
SELECT CASE WHEN
    EXISTS (SELECT 1 FROM vote_delegation
            WHERE drep = ? AND drep_type = ?)
 OR EXISTS (SELECT 1 FROM stake_vote_delegation
            WHERE drep = ? AND drep_type = ?)
 OR EXISTS (SELECT 1 FROM vote_registration_delegation
            WHERE drep = ? AND drep_type = ?)
 OR EXISTS (SELECT 1 FROM stake_vote_registration_delegation
            WHERE drep = ? AND drep_type = ?)
THEN 1 ELSE 0 END`
	var found int
	if err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(query),
		credential, credentialTag,
		credential, credentialTag,
		credential, credentialTag,
		credential, credentialTag,
	).Scan(&found); err != nil {
		return false, fmt.Errorf("check drep delegation target: %w", err)
	}
	return found == 1, nil
}

func (s *Store) DeactivateDreps(
	txn types.Txn,
	credentials []models.StakeCredentialRef,
	slot uint64,
) error {
	if len(credentials) == 0 {
		return nil
	}
	removedSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("DeactivateDreps: resolve db: %w", err)
	}
	// The delegator statement binds the removal slot beside two parameters per
	// DRep.
	chunkSize := max(1, (s.dialect.ParameterLimit()-1)/2)
	for start := 0; start < len(credentials); start += chunkSize {
		end := min(start+chunkSize, len(credentials))
		predicates := make([]string, 0, end-start)
		args := make([]any, 0, (end-start)*2)
		for _, credential := range credentials[start:end] {
			predicates = append(
				predicates,
				"(credential_tag = ? AND credential = ?)",
			)
			args = append(args, credential.Tag, credential.Key)
		}
		query := "UPDATE drep SET active = FALSE WHERE " +
			strings.Join(predicates, " OR ")
		if _, err := db.ExecContext(
			ctx,
			s.dialect.Rebind(query),
			args...,
		); err != nil {
			return fmt.Errorf("deactivate dreps: %w", err)
		}
		// An inactive DRep holds no delegators, as after a deregistration.
		query = "UPDATE drep_delegator SET removed_slot = ? WHERE removed_slot IS NULL AND (" +
			strings.Join(delegatorPredicates(end-start), " OR ") + ")"
		linkArgs := append([]any{removedSlot}, args...)
		if _, err := db.ExecContext(
			ctx,
			s.dialect.Rebind(query),
			linkArgs...,
		); err != nil {
			return fmt.Errorf("remove delegators of deactivated dreps: %w", err)
		}
	}
	return nil
}

func delegatorPredicates(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "(drep_credential_tag = ? AND drep_credential = ?)"
	}
	return out
}

func (s *Store) ClearDanglingDRepDelegations(
	atSlot uint64,
	txn types.Txn,
) (int, error) {
	slot, err := checkedInt64(atSlot)
	if err != nil {
		return 0, err
	}
	var cleared int
	err = s.withWriteTransaction(txn, func(db queryer, ctx context.Context) error {
		var err error
		cleared, err = s.clearDanglingDRepDelegations(ctx, db, slot)
		return err
	})
	return cleared, err
}

func (s *Store) clearDanglingDRepDelegations(
	ctx context.Context,
	db queryer,
	slot int64,
) (int, error) {
	const predicate = `drep IS NOT NULL
  AND drep_type IN (0, 1)
  AND NOT EXISTS (
      SELECT 1 FROM drep
      WHERE drep.credential_tag = account.drep_type
        AND drep.credential = account.drep
        AND drep.active = TRUE
  )`
	insertClear := `
INSERT INTO account_drep_clear (credential_tag, staking_key, added_slot)
SELECT credential_tag, staking_key, ? FROM account
WHERE ` + predicate
	if wrapped, ok := unwrapDialectQueryer(db); ok && wrapped.dialect == "mysql" {
		insertClear = strings.Replace(
			insertClear,
			"INSERT INTO",
			"INSERT IGNORE INTO",
			1,
		)
	} else {
		insertClear += "\nON CONFLICT (credential_tag, staking_key, added_slot) DO NOTHING"
	}
	if _, err := db.ExecContext(ctx, insertClear, slot); err != nil {
		return 0, fmt.Errorf("record dangling DRep delegation clears: %w", err)
	}
	power := s.drepPower()
	dangling, err := power.accountRefsWhere(ctx, db, predicate)
	if err != nil {
		return 0, err
	}
	var cleared int
	if err := power.trackDRepPower(ctx, db, dangling, func(ctx context.Context) error {
		result, err := db.ExecContext(ctx, `
UPDATE account
SET drep = NULL, drep_type = 0, added_slot = ?
WHERE `+predicate, slot)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		cleared = int(affected)
		return nil
	}); err != nil {
		return 0, err
	}
	if _, err := db.ExecContext(ctx, `
UPDATE drep_delegator SET removed_slot = ?
WHERE removed_slot IS NULL
  AND NOT EXISTS (
      SELECT 1 FROM account a JOIN drep d
        ON d.credential_tag = a.drep_type AND d.credential = a.drep
      WHERE a.credential_tag = drep_delegator.stake_credential_tag
        AND a.staking_key = drep_delegator.stake_credential
        AND a.active = TRUE AND a.drep_type IN (0, 1)
        AND a.drep = drep_delegator.drep_credential
        AND a.drep_type = drep_delegator.drep_credential_tag
        AND d.active = TRUE
  )`, slot); err != nil {
		return cleared, fmt.Errorf("close stale DRep delegator links: %w", err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO drep_delegator (
    drep_credential_tag, drep_credential, stake_credential_tag,
    stake_credential, added_slot
)
SELECT d.credential_tag, d.credential, a.credential_tag, a.staking_key, ?
FROM account a
JOIN drep d
  ON d.credential_tag = a.drep_type
 AND d.credential = a.drep
WHERE a.active = TRUE
  AND a.staking_key IS NOT NULL
  AND LENGTH(a.staking_key) > 0
  AND a.drep IS NOT NULL
  AND a.drep_type IN (0, 1)
  AND d.active = TRUE
  AND NOT EXISTS (
      SELECT 1 FROM drep_delegator existing
      WHERE existing.drep_credential_tag = d.credential_tag
        AND existing.drep_credential = d.credential
        AND existing.stake_credential_tag = a.credential_tag
        AND existing.stake_credential = a.staking_key
        AND existing.removed_slot IS NULL
  )`, slot); err != nil {
		return cleared, fmt.Errorf("rebuild DRep delegator links from accounts: %w", err)
	}
	return cleared, nil
}

func expandDrepCollectionQuery(query string, count int) string {
	in := "IN (" + bindPlaceholders(count) + ")"
	return strings.Replace(query, "IN ?", in, 2)
}

func drepCollectionArgs[T any](values []T, expiryEpoch uint64) []any {
	ret := make([]any, 0, len(values)*2+2)
	if expiryEpoch > 0 {
		ret = append(ret, expiryEpoch)
	}
	for i := range values {
		ret = append(ret, values[i])
	}
	if expiryEpoch > 0 {
		ret = append(ret, expiryEpoch)
	}
	for i := range values {
		ret = append(ret, values[i])
	}
	return ret
}

type drepQueryParams struct {
	AnchorUrl         sql.NullString
	Credential        []byte
	AnchorHash        []byte
	AddedSlot         sql.NullInt64
	CredentialTag     int64
	LastActivityEpoch sql.NullInt64
	ExpiryEpoch       sql.NullInt64
	Active            sql.NullBool
}

func drepParams(drep *models.Drep) (drepQueryParams, error) {
	addedSlot, err := checkedInt64(drep.AddedSlot)
	if err != nil {
		return drepQueryParams{}, err
	}
	lastActivity, err := checkedInt64(drep.LastActivityEpoch)
	if err != nil {
		return drepQueryParams{}, err
	}
	expiry, err := checkedInt64(drep.ExpiryEpoch)
	if err != nil {
		return drepQueryParams{}, err
	}
	return drepQueryParams{
		AnchorUrl:         validString(drep.AnchorURL),
		Credential:        drep.Credential,
		AnchorHash:        drep.AnchorHash,
		AddedSlot:         validInt64(addedSlot),
		CredentialTag:     int64(drep.CredentialTag),
		LastActivityEpoch: validInt64(lastActivity),
		ExpiryEpoch:       validInt64(expiry),
		Active:            validBool(drep.Active),
	}, nil
}

func drepRegistrationParams(
	registration *models.RegistrationDrep,
) (sqlitequery.ImportDrepRegistrationParams, error) {
	certificateID, err := checkedInt64(uint64(registration.CertificateID))
	if err != nil {
		return sqlitequery.ImportDrepRegistrationParams{}, err
	}
	addedSlot, err := checkedInt64(registration.AddedSlot)
	if err != nil {
		return sqlitequery.ImportDrepRegistrationParams{}, err
	}
	return sqlitequery.ImportDrepRegistrationParams{
		AnchorUrl:      validString(registration.AnchorURL),
		DrepCredential: registration.DrepCredential,
		AnchorHash:     registration.AnchorHash,
		CertificateID:  validInt64(certificateID),
		CredentialTag:  int64(registration.CredentialTag),
		AddedSlot:      validInt64(addedSlot),
		DepositAmount:  validString(decimalUint64(registration.DepositAmount)),
	}, nil
}

// IterateDreps calls fn with every DRep row, active or not, in no
// particular order. fn's DRep is its own to keep.
func (s *Store) IterateDreps(
	txn types.Txn,
	fn func(*models.Drep) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `
SELECT anchor_url, credential, anchor_hash, id, added_slot, credential_tag,
       last_activity_epoch, expiry_epoch, active
FROM drep`)
	if err != nil {
		return fmt.Errorf("iterate dreps: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row sqlitequery.Drep
		if err := rows.Scan(
			&row.AnchorUrl, &row.Credential, &row.AnchorHash, &row.ID,
			&row.AddedSlot, &row.CredentialTag, &row.LastActivityEpoch,
			&row.ExpiryEpoch, &row.Active,
		); err != nil {
			return fmt.Errorf("iterate dreps: %w", err)
		}
		if err := fn(drepFromSQLite(row)); err != nil {
			return err
		}
	}
	return rows.Err()
}

// IterateLiveDrepDelegators calls fn with every live DRep delegator link:
// the DRep and the stake credential delegating to it.
func (s *Store) IterateLiveDrepDelegators(
	txn types.Txn,
	fn func(drep, stake models.StakeCredentialRef) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `
SELECT drep_credential_tag, drep_credential, stake_credential_tag,
       stake_credential
FROM drep_delegator WHERE removed_slot IS NULL`)
	if err != nil {
		return fmt.Errorf("iterate drep delegators: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var drepTag, stakeTag int64
		var drep, stake []byte
		if err := rows.Scan(&drepTag, &drep, &stakeTag, &stake); err != nil {
			return fmt.Errorf("iterate drep delegators: %w", err)
		}
		if err := fn(
			models.NewStakeCredentialRef(uint8(drepTag), drep),   //nolint:gosec // a credential tag
			models.NewStakeCredentialRef(uint8(stakeTag), stake), //nolint:gosec // a credential tag
		); err != nil {
			return err
		}
	}
	return rows.Err()
}

func drepFromSQLite(row sqlitequery.Drep) *models.Drep {
	return &models.Drep{
		AnchorURL:         row.AnchorUrl.String,
		Credential:        row.Credential,
		AnchorHash:        row.AnchorHash,
		ID:                uint(row.ID),
		AddedSlot:         uint64(row.AddedSlot.Int64),
		CredentialTag:     uint8(row.CredentialTag),
		LastActivityEpoch: uint64(row.LastActivityEpoch.Int64),
		ExpiryEpoch:       uint64(row.ExpiryEpoch.Int64),
		Active:            row.Active.Bool,
	}
}

func validInt64(value int64) sql.NullInt64 {
	return sql.NullInt64{Int64: value, Valid: true}
}

func validString(value string) sql.NullString {
	return sql.NullString{String: value, Valid: true}
}

func validBool(value bool) sql.NullBool {
	return sql.NullBool{Bool: value, Valid: true}
}

// GetDrepLastRegistrationDeposits returns the most recent registration
// deposit of every active DRep in one query, keyed by
// models.DrepDepositKey. Credentials with no registration_drep row are
// absent from the map. See GetDrepLastRegistrationDeposit for why
// bootstrap-slot import rows are not filtered out.
func (s *Store) GetDrepLastRegistrationDeposits(
	txn types.Txn,
) (map[string]uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	rows, err := q.GetDrepLastRegistrationDeposits(ctx)
	if err != nil {
		return nil, fmt.Errorf("get drep last registration deposits: %w", err)
	}
	deposits := make(map[string]uint64, len(rows))
	for _, row := range rows {
		if !row.DepositAmount.Valid {
			continue
		}
		deposit, err := parseUint64(
			"drep last registration deposit",
			row.DepositAmount.String,
		)
		if err != nil {
			return nil, err
		}
		tag, err := checkedUint8(row.CredentialTag)
		if err != nil {
			return nil, err
		}
		deposits[models.DrepDepositKey(tag, row.DrepCredential)] = deposit
	}
	return deposits, nil
}
