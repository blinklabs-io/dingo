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

package badgerutxo

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// Maintained pool stake and the changed-credential set.
//
// The epoch-boundary stake capture reads the credentials that changed since
// the previous capture instead of every credential. Two derived families
// make that possible:
//
//	! <len:1> <pool>                  stake, delegating account count and how
//	                                  many hold a positive amount
//	& <seq:8 BE> <tag:1> <key>        a credential whose contribution changed
//
// A pool's stake is, over the active accounts delegating to it, each
// account's UTxO stake (its stake sum) and reward balance. Like the DRep
// power rows, both families are written by the writers of their inputs (an
// account row, a stake sum) in the transaction that writes them, so a
// rollback, which restores the inputs through those writers, restores them.
// Neither is journaled.
//
// The dirty rows carry the journal sequence their transaction began at. A
// capture's cutoff is the sequence the commit that began it started at, so
// the rows of that commit, which cannot be ordered against the capture's own
// writes, are never below it and the next capture reads them; rows below the
// cutoff were read by the capture and are deleted.
//
// The capture record (StakeCaptureTag) names the stored stake input set the
// dirty rows are measured against. It is valid only while no rollback has
// run since it was written (the rollback counter it holds is the current
// one), which is how a rollback across captures makes the next one read every
// credential.
//
// A CIP-0163 gate at epoch E leaves out the accounts whose expiration epoch
// is nonzero and below E. Two more families serve a gated capture:
//
//	( <len:1> <pool> <exp:8 BE>       the pool row's part held by accounts
//	                                  expiring at exp
//	) <exp:8 BE> <tag:1> <key>        an account delegating to a pool, by its
//	                                  expiration
//
// The account writer moves an account between them as its expiration
// changes, and marks it dirty, as it does for a change of pool.
//
// poolStakeKey is set when the pool rows agree with their inputs.

type poolDelta struct{ stake, delegators, funded int64 }

// poolExpKey names a PoolExpiringTag row.
type poolExpKey struct {
	pool string
	exp  uint64
}

func poolExpiringRowKey(k poolExpKey) ([]byte, error) {
	n, err := keyPartLen([]byte(k.pool))
	if err != nil {
		return nil, err
	}
	b := append([]byte{PoolExpiringTag, n}, k.pool...)
	return binary.BigEndian.AppendUint64(b, k.exp), nil
}

func accountExpiryKey(exp uint64, tag uint8, key []byte) []byte {
	b := binary.BigEndian.AppendUint64([]byte{AccountExpiryTag}, exp)
	return append(append(b, tag), key...)
}

func poolStakeRowKey(pool []byte) ([]byte, error) {
	n, err := keyPartLen(pool)
	if err != nil {
		return nil, err
	}
	return append([]byte{PoolStakeTag, n}, pool...), nil
}

func encodePoolStake(stake, delegators, funded uint64) []byte {
	b := binary.BigEndian.AppendUint64(nil, stake)
	b = binary.BigEndian.AppendUint64(b, delegators)
	return binary.BigEndian.AppendUint64(b, funded)
}

func decodePoolStake(v []byte) (stake, delegators, funded uint64, err error) {
	if len(v) != 24 {
		return 0, 0, 0, errors.New("badgerutxo: malformed pool stake row")
	}
	return binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:]),
		binary.BigEndian.Uint64(v[16:]), nil
}

// readJournalSeq returns the sequence number the next journal record takes.
func readJournalSeq(txn *badger.Txn) (uint64, error) {
	return readUint64(txn, seqKey)
}

// noteJournalSeq records seq as the sequence the transaction began at unless
// one is already recorded. A caller passes the value before the transaction
// first writes the sequence.
func (p *powerTx) noteJournalSeq(seq uint64) {
	if !p.seqKnown {
		p.seq, p.seqKnown = seq, true
	}
}

func dirtyKey(seq uint64, tag uint8, key []byte) []byte {
	k := binary.BigEndian.AppendUint64([]byte{StakeDirtyTag}, seq)
	return append(append(k, tag), key...)
}

func (p *powerTx) markDirty(tag uint8, key []byte) {
	p.dirty[string(credKey(tag, key))] = struct{}{}
}

// poolAdd moves the totals of pool, and of its expiration row exp when that
// is nonzero.
func (p *powerTx) poolAdd(
	pool []byte,
	exp uint64,
	sign int64,
	utxo, reward uint64,
) error {
	u, err := i64(utxo)
	if err != nil {
		return err
	}
	r, err := i64(reward)
	if err != nil {
		return err
	}
	d := p.pools[string(pool)]
	if d == nil {
		d = &poolDelta{}
		p.pools[string(pool)] = d
	}
	d.stake += sign * (u + r)
	d.delegators += sign
	if u+r > 0 {
		d.funded += sign
	}
	if exp == 0 {
		return nil
	}
	k := poolExpKey{string(pool), exp}
	e := p.poolExp[k]
	if e == nil {
		e = &poolDelta{}
		p.poolExp[k] = e
	}
	e.stake += sign * (u + r)
	e.delegators += sign
	if u+r > 0 {
		e.funded += sign
	}
	return nil
}

// poolAccount follows a write of the account of (tag, key), old being its row
// before and r its row after, nil for none.
func (p *powerTx) poolAccount(
	txn *badger.Txn,
	tag uint8,
	key []byte,
	old, r *AccountRow,
) error {
	was := old != nil && delegatesToPool(*old)
	is := r != nil && delegatesToPool(*r)
	if !was && !is {
		return nil
	}
	if was && is && bytes.Equal(old.Pool, r.Pool) && old.Reward == r.Reward &&
		old.ExpirationEpoch == r.ExpirationEpoch {
		return nil
	}
	utxo, err := readUint64(txn, aggKey(p.s.stakeCodec.Key(tag, key)))
	if err != nil {
		return err
	}
	if was {
		if err := p.poolAdd(old.Pool, old.ExpirationEpoch, -1, utxo, old.Reward); err != nil {
			return err
		}
		if old.ExpirationEpoch != 0 {
			if err := txn.Delete(accountExpiryKey(old.ExpirationEpoch, tag, key)); err != nil {
				return err
			}
		}
	}
	if is {
		if err := p.poolAdd(r.Pool, r.ExpirationEpoch, 1, utxo, r.Reward); err != nil {
			return err
		}
		if r.ExpirationEpoch != 0 {
			if err := txn.Set(accountExpiryKey(r.ExpirationEpoch, tag, key), nil); err != nil {
				return err
			}
		}
	}
	p.markDirty(tag, key)
	return nil
}

// poolSum follows a write of the stake sum under sumKey to next.
func (p *powerTx) poolSum(txn *badger.Txn, sumKey []byte, next uint64) error {
	tag, cred, ok := p.s.stakeCodec.Parse(sumKey)
	if !ok {
		return nil
	}
	a, had, err := getAccount(txn, tag, cred)
	if err != nil || !had || !delegatesToPool(a) {
		return err
	}
	prev, err := readUint64(txn, aggKey(sumKey))
	if err != nil || prev == next {
		return err
	}
	n, err := i64(next)
	if err != nil {
		return err
	}
	o, err := i64(prev)
	if err != nil {
		return err
	}
	d := p.pools[string(a.Pool)]
	if d == nil {
		d = &poolDelta{}
		p.pools[string(a.Pool)] = d
	}
	var funded int64
	if (prev+a.Reward > 0) != (next+a.Reward > 0) {
		if next+a.Reward > 0 {
			funded = 1
		} else {
			funded = -1
		}
	}
	d.stake += n - o
	d.funded += funded
	if a.ExpirationEpoch != 0 {
		k := poolExpKey{string(a.Pool), a.ExpirationEpoch}
		e := p.poolExp[k]
		if e == nil {
			e = &poolDelta{}
			p.poolExp[k] = e
		}
		e.stake += n - o
		e.funded += funded
	}
	p.markDirty(tag, cred)
	return nil
}

// finishPool writes the transaction's changes to the pool rows and its dirty
// rows.
func (p *powerTx) finishPool(txn *badger.Txn) error {
	for pool, d := range p.pools {
		if d.stake == 0 && d.delegators == 0 && d.funded == 0 {
			continue
		}
		k, err := poolStakeRowKey([]byte(pool))
		if err != nil {
			return err
		}
		var stake, delegators, funded uint64
		if v, ok, err := getRow(txn, k); err != nil {
			return err
		} else if ok {
			if stake, delegators, funded, err = decodePoolStake(v); err != nil {
				return err
			}
		}
		ns := int64(stake) + d.stake           //nolint:gosec // lovelace fits int64
		nd := int64(delegators) + d.delegators //nolint:gosec // a count
		nf := int64(funded) + d.funded         //nolint:gosec // a count
		if ns < 0 || nd < 0 || nf < 0 || nf > nd {
			return fmt.Errorf(
				"badgerutxo: pool %x stake %d, delegators %d, funded %d out of range",
				pool, ns, nd, nf,
			)
		}
		if nd == 0 {
			if ns != 0 {
				return fmt.Errorf(
					"badgerutxo: pool %x keeps %d lovelace with no delegators",
					pool, ns,
				)
			}
			if err := txn.Delete(k); err != nil {
				return err
			}
			continue
		}
		if err := txn.Set(
			k, encodePoolStake(uint64(ns), uint64(nd), uint64(nf)),
		); err != nil {
			return err
		}
	}
	for k, d := range p.poolExp {
		if d.stake == 0 && d.delegators == 0 && d.funded == 0 {
			continue
		}
		rk, err := poolExpiringRowKey(k)
		if err != nil {
			return err
		}
		var stake, delegators, funded uint64
		if v, ok, err := getRow(txn, rk); err != nil {
			return err
		} else if ok {
			if stake, delegators, funded, err = decodePoolStake(v); err != nil {
				return err
			}
		}
		ns := int64(stake) + d.stake           //nolint:gosec // lovelace fits int64
		nd := int64(delegators) + d.delegators //nolint:gosec // a count
		nf := int64(funded) + d.funded         //nolint:gosec // a count
		if ns < 0 || nd < 0 || nf < 0 || nf > nd || (nd == 0 && ns != 0) {
			return fmt.Errorf(
				"badgerutxo: pool %x expiring at %d stake %d, delegators %d, funded %d out of range",
				k.pool, k.exp, ns, nd, nf,
			)
		}
		if nd == 0 {
			if err := txn.Delete(rk); err != nil {
				return err
			}
			continue
		}
		if err := txn.Set(
			rk, encodePoolStake(uint64(ns), uint64(nd), uint64(nf)),
		); err != nil {
			return err
		}
	}
	if len(p.dirty) > 0 && !p.seqKnown {
		seq, err := readJournalSeq(txn)
		if err != nil {
			return err
		}
		p.noteJournalSeq(seq)
	}
	for c := range p.dirty {
		if err := txn.Set(
			dirtyKey(p.seq, c[0], []byte(c[1:])), nil,
		); err != nil {
			return err
		}
	}
	return nil
}

// poolStakeState is pool stake computed from the account and sum rows alone.
type poolStakeState map[string]poolDelta

// poolStakeRecompute is every derived pool family computed from the account
// and sum rows alone: the pool rows, their expiration parts and the expiry
// index keys.
type poolStakeRecompute struct {
	pools    poolStakeState
	expiring map[poolExpKey]poolDelta
	index    map[string]struct{}
}

func (s *Store) recomputePoolStake(
	txn *badger.Txn,
	progress func(accounts int),
) (*poolStakeRecompute, error) {
	out := &poolStakeRecompute{
		pools:    poolStakeState{},
		expiring: map[poolExpKey]poolDelta{},
		index:    map[string]struct{}{},
	}
	st := out.pools
	seen := 0
	err := eachPrefix(txn, []byte{AccountTag}, func(k, v []byte) error {
		r, err := decodeAccount(k[1:], v)
		if err != nil {
			return err
		}
		if seen++; progress != nil && seen%powerProgressEvery == 0 {
			progress(seen)
		}
		if !delegatesToPool(r) {
			return nil
		}
		utxo, err := readUint64(txn, aggKey(s.stakeCodec.Key(r.Tag, r.Key)))
		if err != nil {
			return err
		}
		total, err := i64(utxo + r.Reward)
		if err != nil {
			return err
		}
		d := st[string(r.Pool)]
		d.stake += total
		d.delegators++
		if total > 0 {
			d.funded++
		}
		st[string(r.Pool)] = d
		if r.ExpirationEpoch != 0 {
			k := poolExpKey{string(r.Pool), r.ExpirationEpoch}
			e := out.expiring[k]
			e.stake += total
			e.delegators++
			if total > 0 {
				e.funded++
			}
			out.expiring[k] = e
			out.index[string(accountExpiryKey(r.ExpirationEpoch, r.Tag, r.Key))] = struct{}{}
		}
		return nil
	})
	return out, err
}

// poolStakePrefixes are the families derived from the pool stake inputs and
// the capture state that goes with them.
var poolStakePrefixes = [][]byte{
	{PoolStakeTag},
	{PoolExpiringTag},
	{AccountExpiryTag},
	{StakeDirtyTag},
	{StakeCaptureTag},
}

// InvalidatePoolStake clears the marker and drops the pool stake rows, the
// dirty rows and the capture record, for a load that replaces an input family
// without going through the writers, or for rows found to disagree with each
// other. The next capture reads every credential, and the next open builds the
// rows again.
func (s *Store) InvalidatePoolStake() error {
	kept, err := s.hasMarker(poolStakeKey)
	if err != nil || !kept {
		return err
	}
	if err := s.update(func(txn *badger.Txn) error {
		return txn.Delete(poolStakeKey)
	}); err != nil {
		return err
	}
	return s.db.DropPrefix(poolStakePrefixes...)
}

// EnsurePoolStake builds the pool stake rows from the accounts and stake sums
// when the store does not keep them, as an existing store lacks them until it
// opens, and when a load or bootstrap dropped them. It does nothing before the
// accounts are loaded, or without a stake key codec. The caller must not apply
// changes while it runs.
func (s *Store) EnsurePoolStake() error {
	if !s.powerEnabled() || s.snap != nil {
		return nil
	}
	kept, err := s.hasMarker(poolStakeKey)
	if err != nil || kept {
		return err
	}
	loaded, err := s.hasMarker(accountsKey)
	if err != nil || !loaded {
		return err
	}
	if err := s.db.DropPrefix(poolStakePrefixes...); err != nil {
		return fmt.Errorf("badgerutxo: drop pool stake rows: %w", err)
	}
	wb := s.newWriteBatch()
	defer wb.Cancel()
	start := time.Now()
	s.logger().Info("building pool stake")
	err = s.view(func(txn *badger.Txn) error {
		st, err := s.recomputePoolStake(txn, func(n int) {
			s.logger().Info("building pool stake", "accounts_scanned", n,
				"elapsed", time.Since(start).Round(time.Second))
		})
		if err != nil {
			return err
		}
		for k, d := range st.expiring {
			rk, err := poolExpiringRowKey(k)
			if err != nil {
				return err
			}
			if err := wb.Set(rk, encodePoolStake( //nolint:gosec // lovelace and counts are not negative
				uint64(d.stake), uint64(d.delegators), uint64(d.funded), //nolint:gosec // not negative
			)); err != nil {
				return err
			}
		}
		for k := range st.index {
			if err := wb.Set([]byte(k), nil); err != nil {
				return err
			}
		}
		for pool, d := range st.pools {
			k, err := poolStakeRowKey([]byte(pool))
			if err != nil {
				return err
			}
			if err := wb.Set(k, encodePoolStake( //nolint:gosec // lovelace and counts are not negative
				uint64(d.stake), uint64(d.delegators), uint64(d.funded), //nolint:gosec // not negative
			)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: build pool stake rows: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: build pool stake rows: %w", err)
	}
	if err := s.update(func(txn *badger.Txn) error {
		if err := txn.Delete(legacyPoolStakeKey); err != nil {
			return err
		}
		return txn.Set(poolStakeKey, loadedMarker)
	}); err != nil {
		return err
	}
	s.logger().Info("built pool stake",
		"elapsed", time.Since(start).Round(time.Millisecond))
	return nil
}

// PoolStake is one pool's maintained live stake.
type PoolStake struct {
	Pool       []byte
	Stake      uint64
	Delegators uint64
	// Funded is how many of the Delegators hold a positive amount.
	Funded uint64
}

// StakeCaptureRecord names the stored stake input set the dirty rows are
// measured against.
type StakeCaptureRecord struct {
	// Epoch is the epoch of the capture that wrote the record.
	Epoch uint64
	// BaseEpoch is the epoch whose stored set that capture was measured
	// against; HasBase is false for a capture that read every credential.
	BaseEpoch uint64
	HasBase   bool
	// Valid is set once the capture's stored set is complete.
	Valid bool
	// RollbackSeq is the rollback counter the record was written at.
	RollbackSeq uint64
	// Cutoff is the journal sequence below which dirty rows were read by the
	// capture.
	Cutoff uint64
	// Owners are the credentials whose stored stake input carries the owner
	// flag.
	Owners []CaptureCredential
	// ExpiryEpoch is the CIP-0163 gate epoch the capture read under, zero
	// for off.
	ExpiryEpoch uint64
}

// CaptureCredential is a stake credential.
type CaptureCredential struct {
	Tag uint8
	Key []byte
}

const (
	captureValid   byte = 1
	captureHasBase byte = 2
)

func encodeCaptureRecord(r StakeCaptureRecord) []byte {
	b := binary.BigEndian.AppendUint64(nil, r.Epoch)
	b = binary.BigEndian.AppendUint64(b, r.BaseEpoch)
	var f byte
	if r.Valid {
		f |= captureValid
	}
	if r.HasBase {
		f |= captureHasBase
	}
	b = append(b, f)
	b = binary.BigEndian.AppendUint64(b, r.RollbackSeq)
	b = binary.BigEndian.AppendUint64(b, r.Cutoff)
	b = binary.BigEndian.AppendUint32(b, uint32(len(r.Owners))) //nolint:gosec // bounded by the pool count
	for _, o := range r.Owners {
		b = append(b, o.Tag, byte(len(o.Key))) //nolint:gosec // a stake credential is 28 bytes
		b = append(b, o.Key...)
	}
	// A record written before the gate epoch was kept ends after the owners;
	// such a record was valid only with the gate off.
	return binary.BigEndian.AppendUint64(b, r.ExpiryEpoch)
}

func decodeCaptureRecord(v []byte) (StakeCaptureRecord, error) {
	bad := errors.New("badgerutxo: malformed stake capture record")
	if len(v) < 37 {
		return StakeCaptureRecord{}, bad
	}
	r := StakeCaptureRecord{
		Epoch:       binary.BigEndian.Uint64(v),
		BaseEpoch:   binary.BigEndian.Uint64(v[8:]),
		Valid:       v[16]&captureValid != 0,
		HasBase:     v[16]&captureHasBase != 0,
		RollbackSeq: binary.BigEndian.Uint64(v[17:]),
		Cutoff:      binary.BigEndian.Uint64(v[25:]),
	}
	n := int(binary.BigEndian.Uint32(v[33:]))
	rest := v[37:]
	for range n {
		if len(rest) < 2 || len(rest) < 2+int(rest[1]) {
			return StakeCaptureRecord{}, bad
		}
		r.Owners = append(r.Owners, CaptureCredential{
			Tag: rest[0], Key: bytes.Clone(rest[2 : 2+int(rest[1])]),
		})
		rest = rest[2+int(rest[1]):]
	}
	switch len(rest) {
	case 0:
	case 8:
		r.ExpiryEpoch = binary.BigEndian.Uint64(rest)
	default:
		return StakeCaptureRecord{}, bad
	}
	return r, nil
}

func getCaptureRecord(txn *badger.Txn) (StakeCaptureRecord, bool, error) {
	v, ok, err := getRow(txn, []byte{StakeCaptureTag})
	if err != nil || !ok {
		return StakeCaptureRecord{}, false, err
	}
	r, err := decodeCaptureRecord(v)
	return r, err == nil, err
}

// StakeCaptureOp is a change to the capture record, applied after the commit
// it belongs to.
type StakeCaptureOp struct {
	Kind StakeCaptureKind
	// Epoch is the epoch of the capture.
	Epoch uint64
	// BaseEpoch is, for a begin, the epoch of the stored set the capture is
	// measured against.
	BaseEpoch uint64
	HasBase   bool
	// ExpiryEpoch is, for a begin, the CIP-0163 gate epoch the capture reads
	// under.
	ExpiryEpoch uint64
	// Valid, for a finish, is whether the stored set is complete and may be
	// the base of the next capture.
	Valid bool
	// Owners, for a finish, are the credentials whose stored stake input
	// carries the owner flag.
	Owners []CaptureCredential
	// Sticky, for a finish, are credentials to keep in the dirty set.
	Sticky []CaptureCredential
}

// StakeCaptureKind is what a StakeCaptureOp does.
type StakeCaptureKind uint8

const (
	// StakeCaptureBegin starts a capture: the dirty rows below the commit's
	// start are consumed, and the record is invalid until the finish.
	StakeCaptureBegin StakeCaptureKind = iota
	// StakeCaptureFinish marks the capture's stored set complete.
	StakeCaptureFinish
)

// applyStakeCapture applies ops after the commit they belong to. startSeq is
// the journal sequence the commit began at and rolledBack is whether the
// commit holds a rollback.
func (s *Store) applyStakeCapture(
	ops []StakeCaptureOp,
	startSeq uint64,
	rolledBack bool,
) error {
	if len(ops) == 0 {
		return nil
	}
	var gc *uint64
	err := s.update(func(txn *badger.Txn) error {
		if _, err := txn.Get(poolStakeKey); err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return nil
			}
			return err
		}
		seq, err := readRollbackSeq(txn)
		if err != nil {
			return err
		}
		for _, op := range ops {
			rec, had, err := getCaptureRecord(txn)
			if err != nil {
				return err
			}
			switch op.Kind {
			case StakeCaptureBegin:
				next := StakeCaptureRecord{
					Epoch: op.Epoch, BaseEpoch: op.BaseEpoch,
					HasBase: op.HasBase, RollbackSeq: seq, Cutoff: startSeq,
					ExpiryEpoch: op.ExpiryEpoch,
				}
				if had {
					next.Owners = rec.Owners
				}
				if err := txn.Set(
					[]byte{StakeCaptureTag}, encodeCaptureRecord(next),
				); err != nil {
					return err
				}
				cutoff := startSeq
				gc = &cutoff
			case StakeCaptureFinish:
				for _, c := range op.Sticky {
					if err := txn.Set(
						dirtyKey(startSeq, c.Tag, c.Key), nil,
					); err != nil {
						return err
					}
				}
				if !had || rec.Epoch != op.Epoch {
					continue
				}
				rec.Valid = op.Valid && !rolledBack && rec.RollbackSeq == seq
				if rec.Valid {
					rec.Owners = op.Owners
				}
				if err := txn.Set(
					[]byte{StakeCaptureTag}, encodeCaptureRecord(rec),
				); err != nil {
					return err
				}
			default:
				return fmt.Errorf("badgerutxo: unknown stake capture op %d", op.Kind)
			}
		}
		return nil
	})
	if err != nil || gc == nil {
		return err
	}
	return s.dropDirtyBelow(*gc)
}

// dropDirtyBelow deletes the dirty rows below cutoff in as many transactions
// as it takes: a capture has read them.
func (s *Store) dropDirtyBelow(cutoff uint64) error {
	limit := binary.BigEndian.AppendUint64([]byte{StakeDirtyTag}, cutoff)
	for {
		var keys [][]byte
		err := s.view(func(txn *badger.Txn) error {
			opts := badger.DefaultIteratorOptions
			opts.PrefetchValues = false
			opts.Prefix = []byte{StakeDirtyTag}
			it := txn.NewIterator(opts)
			defer it.Close()
			for it.Rewind(); it.Valid() && len(keys) < dirtyDropBatch; it.Next() {
				if bytes.Compare(it.Item().Key(), limit) >= 0 {
					return nil
				}
				keys = append(keys, it.Item().KeyCopy(nil))
			}
			return nil
		})
		if err != nil || len(keys) == 0 {
			return err
		}
		if err := s.update(func(txn *badger.Txn) error {
			return deleteKeys(txn, keys)
		}); err != nil {
			return err
		}
		if len(keys) < dirtyDropBatch {
			return nil
		}
	}
}

// dirtyDropBatch is how many dirty rows one delete transaction takes.
const dirtyDropBatch = 5000

// PoolStakeView reads the pool stake rows, the dirty rows and the capture
// record from one read transaction.
type PoolStakeView struct {
	s   *Store
	txn *badger.Txn
}

// ViewPoolStake runs fn over the pool stake rows as one read transaction sees
// them. ok is false, and fn is not called, when the store keeps no rows.
func (s *Store) ViewPoolStake(fn func(v *PoolStakeView) error) (ok bool, err error) {
	err = s.view(func(txn *badger.Txn) error {
		if _, err := txn.Get(poolStakeKey); err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return nil
			}
			return err
		}
		ok = true
		return fn(&PoolStakeView{s: s, txn: txn})
	})
	return ok, err
}

// Pools returns the stake of every pool with a delegating account that the
// CIP-0163 gate at expiryEpoch (zero for off) counts: the pool rows less the
// expiration rows below it.
func (v *PoolStakeView) Pools(expiryEpoch uint64) ([]PoolStake, error) {
	var out []PoolStake
	err := eachPrefix(v.txn, []byte{PoolStakeTag}, func(k, val []byte) error {
		if len(k) < 2 || int(k[1]) != len(k)-2 {
			return errors.New("badgerutxo: malformed pool stake key")
		}
		stake, delegators, funded, err := decodePoolStake(val)
		if err != nil {
			return err
		}
		p := PoolStake{
			Pool: k[2:], Stake: stake, Delegators: delegators, Funded: funded,
		}
		if expiryEpoch > 1 {
			if err := v.subtractExpired(&p, expiryEpoch); err != nil {
				return err
			}
		}
		if p.Delegators > 0 {
			out = append(out, p)
		}
		return nil
	})
	return out, err
}

// subtractExpired takes the expiration rows of p's pool below expiryEpoch
// out of p.
func (v *PoolStakeView) subtractExpired(p *PoolStake, expiryEpoch uint64) error {
	n, err := keyPartLen(p.Pool)
	if err != nil {
		return err
	}
	prefix := append([]byte{PoolExpiringTag, n}, p.Pool...)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := v.txn.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) != len(prefix)+8 {
			return errors.New("badgerutxo: malformed pool expiring key")
		}
		if binary.BigEndian.Uint64(k[len(prefix):]) >= expiryEpoch {
			return nil
		}
		val, err := it.Item().ValueCopy(nil)
		if err != nil {
			return err
		}
		stake, delegators, funded, err := decodePoolStake(val)
		if err != nil {
			return err
		}
		if stake > p.Stake || delegators > p.Delegators || funded > p.Funded {
			return fmt.Errorf(
				"badgerutxo: pool %x expired part exceeds its total", p.Pool,
			)
		}
		p.Stake -= stake
		p.Delegators -= delegators
		p.Funded -= funded
	}
	return nil
}

// AccountsExpiringBetween returns the accounts delegating to a pool whose
// expiration epoch is at least lo and below hi.
func (v *PoolStakeView) AccountsExpiringBetween(lo, hi uint64) ([]CaptureCredential, error) {
	var out []CaptureCredential
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Prefix = []byte{AccountExpiryTag}
	it := v.txn.NewIterator(opts)
	defer it.Close()
	for it.Seek(binary.BigEndian.AppendUint64([]byte{AccountExpiryTag}, lo)); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) < 10 {
			return nil, errors.New("badgerutxo: malformed account expiry key")
		}
		if binary.BigEndian.Uint64(k[1:]) >= hi {
			break
		}
		out = append(out, CaptureCredential{Tag: k[9], Key: bytes.Clone(k[10:])})
	}
	return out, nil
}

// Contribution returns the pool the account of (tag, key) delegates to, what
// the pool rows hold for it, its UTxO stake and reward balance, and its
// expiration epoch; ok is false when it adds to no pool.
func (v *PoolStakeView) Contribution(
	tag uint8,
	key []byte,
) (pool []byte, stake uint64, expiration uint64, ok bool, err error) {
	a, had, err := getAccount(v.txn, tag, key)
	if err != nil || !had || !delegatesToPool(a) {
		return nil, 0, 0, false, err
	}
	utxo, err := readUint64(v.txn, aggKey(v.s.stakeCodec.Key(tag, key)))
	if err != nil {
		return nil, 0, 0, false, err
	}
	return a.Pool, utxo + a.Reward, a.ExpirationEpoch, true, nil
}

// Record returns the capture record; ok is false when there is none.
func (v *PoolStakeView) Record() (StakeCaptureRecord, bool, error) {
	return getCaptureRecord(v.txn)
}

// RollbackSeq returns the rollback counter.
func (v *PoolStakeView) RollbackSeq() (uint64, error) {
	return readRollbackSeq(v.txn)
}

// Dirty returns the credentials marked at or above cutoff.
func (v *PoolStakeView) Dirty(cutoff uint64) ([]CaptureCredential, error) {
	var out []CaptureCredential
	seen := map[string]struct{}{}
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Prefix = []byte{StakeDirtyTag}
	it := v.txn.NewIterator(opts)
	defer it.Close()
	start := binary.BigEndian.AppendUint64([]byte{StakeDirtyTag}, cutoff)
	for it.Seek(start); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) < 11 {
			return nil, errors.New("badgerutxo: malformed dirty stake key")
		}
		c := string(k[9:])
		if _, ok := seen[c]; ok {
			continue
		}
		seen[c] = struct{}{}
		out = append(out, CaptureCredential{Tag: k[9], Key: bytes.Clone(k[10:])})
	}
	return out, nil
}

// Row returns the row under k.
func (v *PoolStakeView) Row(k []byte) ([]byte, bool, error) {
	return getRow(v.txn, k)
}

// Each calls fn with every row under prefix, in key order.
func (v *PoolStakeView) Each(prefix []byte, fn func(k, v []byte) error) error {
	return eachPrefix(v.txn, prefix, fn)
}

// Open stake spans are indexed by credential, so a capture finds the stored
// input of a changed credential without scanning the spans:
//
//	* <tag:1> <key:28>   valued with the span's pool (28 bytes) and first
//	                     epoch (8 bytes BE)

// OpenSpanKey keys the open-span index row of a credential.
func OpenSpanKey(tag uint8, key []byte) []byte {
	return append([]byte{OpenSpanTag, tag}, key...)
}

// EncodeOpenSpan is the value of an open-span index row.
func EncodeOpenSpan(pool []byte, first uint64) []byte {
	return binary.BigEndian.AppendUint64(bytes.Clone(pool), first)
}

// DecodeOpenSpan splits an open-span index value.
func DecodeOpenSpan(v []byte) (pool []byte, first uint64, err error) {
	if len(v) != RewardHashLen+8 {
		return nil, 0, errors.New("badgerutxo: malformed open span index row")
	}
	return v[:RewardHashLen], binary.BigEndian.Uint64(v[RewardHashLen:]), nil
}

// SpanIndexKept reports whether the open-span index names every open span.
func (s *Store) SpanIndexKept() (bool, error) {
	return s.hasMarker(spanIndexKey)
}

// EnsureSpanIndex builds the open-span index from the spans when the store
// does not keep it. The caller must not apply changes while it runs.
func (s *Store) EnsureSpanIndex() error {
	if s.snap != nil {
		return nil
	}
	kept, err := s.hasMarker(spanIndexKey)
	if err != nil || kept {
		return err
	}
	wb := s.newWriteBatch()
	defer wb.Cancel()
	err = s.view(func(txn *badger.Txn) error {
		return eachPrefix(txn, RewardStakeSpanPrefix(), func(k, v []byte) error {
			pool, tag, cred, first, err := DecodeRewardStakeSpanKey(k)
			if err != nil {
				return err
			}
			if len(v) < 8 || binary.BigEndian.Uint64(v) != RewardSpanOpen {
				return nil
			}
			return wb.Set(OpenSpanKey(tag, cred), EncodeOpenSpan(pool, first))
		})
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: build open span index: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: build open span index: %w", err)
	}
	return s.update(func(txn *badger.Txn) error {
		return txn.Set(spanIndexKey, loadedMarker)
	})
}
