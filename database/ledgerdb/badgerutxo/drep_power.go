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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// Maintained DRep voting power.
//
// A DRep's power is, over the active accounts delegating to it, each
// account's UTxO stake (its stake sum), its reward balance and, for the
// credited reward rounds, its unfolded reward outputs. Three families keep it
// current so a read is a few point gets:
//
//	4 <type:1> <len:1> <drep>              power and delegating account count
//	5 <tag:1> <key>                        one account's contribution
//	6 <epoch:8 BE> <type:1> <len:1> <drep> the DRep's unfolded outputs of epoch
//
// The families are derived rows. Every writer of an input (an account row, a
// stake sum, a reward output row) calls into a per-transaction powerTx in the
// transaction that writes it, so the rows agree with their inputs at every
// commit and a rollback, which restores the inputs through those same
// writers, restores the totals. They carry no journal entries of their own: a
// rollback to a point inside a multi-block batch would need the derived value
// as of each slot, which the inputs' own journals already give.
//
// A reward round makes the unfolded outputs of its epoch count for every
// account at once, so the outputs are kept per epoch and DRep (family 6) and
// the credited epochs are chosen at read time from the round rows, which
// keeps a round credit from touching every delegator.
//
// A CIP-0163 gate at epoch E leaves out the accounts whose expiration epoch
// is nonzero and below E. Two more families split the totals of the accounts
// with an expiration by that epoch, so a gated read subtracts the expired
// part with a range read per DRep:
//
//	% <type:1> <len:1> <drep> <exp:8 BE>              power and count
//	^ <epoch:8 BE> <type:1> <len:1> <drep> <exp:8 BE> unfolded outputs of epoch
//
// A contribution records the account's expiration, so the writers move an
// account's part between those rows as they move it between DReps.
//
// drepPowerKey is set when the rows agree with their inputs. A store opened
// without a stake key codec cannot maintain them and clears it.

// StakeKeyCodec translates between a stake credential and the key the
// aggregator keeps its UTxO stake sum under, which the store otherwise treats
// as opaque.
type StakeKeyCodec struct {
	// Parse returns the credential a sum key names; ok is false for a key of
	// another kind, such as a pointer address.
	Parse func(sumKey []byte) (tag uint8, cred []byte, ok bool)
	// Key returns the sum key of a credential.
	Key func(tag uint8, cred []byte) []byte
}

// WithStakeKeyCodec lets the store maintain DRep voting power from the sums
// the aggregator keeps. Without it the store keeps none.
func WithStakeKeyCodec(c StakeKeyCodec) Option {
	return func(s *Store) { s.stakeCodec = c }
}

func (s *Store) powerEnabled() bool {
	return s.stakeCodec.Parse != nil && s.stakeCodec.Key != nil
}

type drepRef struct {
	typ  uint8
	drep string
}

func (d drepRef) key(tag byte) ([]byte, error) {
	n, err := keyPartLen([]byte(d.drep))
	if err != nil {
		return nil, err
	}
	return append([]byte{tag, d.typ, n}, d.drep...), nil
}

func drepPowerRowKey(d drepRef) ([]byte, error) { return d.key(DRepPowerTag) }

func drepPendingRowKey(epoch uint64, d drepRef) ([]byte, error) {
	return drepPendingPrefix(DRepPendingTag, epoch, d)
}

func drepPendingPrefix(tag byte, epoch uint64, d drepRef) ([]byte, error) {
	n, err := keyPartLen([]byte(d.drep))
	if err != nil {
		return nil, err
	}
	k := binary.BigEndian.AppendUint64([]byte{tag}, epoch)
	k = append(k, d.typ, n)
	return append(k, d.drep...), nil
}

// expiringRef names a DRepExpiringTag row: a DRep and an expiration epoch.
type expiringRef struct {
	drep drepRef
	exp  uint64
}

func drepExpiringRowKey(e expiringRef) ([]byte, error) {
	k, err := e.drep.key(DRepExpiringTag)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(k, e.exp), nil
}

type expiringPendingKey struct {
	epoch uint64
	ref   expiringRef
}

func drepExpiringPendingRowKey(k expiringPendingKey) ([]byte, error) {
	p, err := drepPendingPrefix(DRepExpiringPendingTag, k.epoch, k.ref.drep)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(p, k.ref.exp), nil
}

// contribution is what one account adds to its DRep's power. exp is the
// account's CIP-0163 expiration epoch, zero when unset.
type contribution struct {
	drep   drepRef
	utxo   uint64
	reward uint64
	exp    uint64
}

func (c contribution) total() uint64 { return c.utxo + c.reward }

func contribKey(tag uint8, key []byte) []byte {
	return append([]byte{DRepContribTag}, credKey(tag, key)...)
}

func encodeContribution(c contribution) []byte {
	b := []byte{c.drep.typ}
	b = binary.BigEndian.AppendUint64(b, c.utxo)
	b = binary.BigEndian.AppendUint64(b, c.reward)
	b = binary.BigEndian.AppendUint64(b, c.exp)
	return append(b, c.drep.drep...)
}

func decodeContribution(v []byte) (contribution, error) {
	if len(v) < 25 {
		return contribution{}, errors.New("badgerutxo: malformed DRep contribution")
	}
	return contribution{
		drep:   drepRef{typ: v[0], drep: string(v[25:])},
		utxo:   binary.BigEndian.Uint64(v[1:]),
		reward: binary.BigEndian.Uint64(v[9:]),
		exp:    binary.BigEndian.Uint64(v[17:]),
	}, nil
}

func getContribution(
	txn *badger.Txn,
	tag uint8,
	key []byte,
) (contribution, bool, error) {
	v, ok, err := getRow(txn, contribKey(tag, key))
	if err != nil || !ok {
		return contribution{}, false, err
	}
	c, err := decodeContribution(v)
	return c, err == nil, err
}

func encodePower(power, count uint64) []byte {
	b := binary.BigEndian.AppendUint64(nil, power)
	return binary.BigEndian.AppendUint64(b, count)
}

func decodePower(v []byte) (power, count uint64, err error) {
	if len(v) != 16 {
		return 0, 0, errors.New("badgerutxo: malformed DRep power row")
	}
	return binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:]), nil
}

type powerDelta struct{ power, count int64 }

type pendingKey struct {
	epoch uint64
	drep  drepRef
}

// powerTx accumulates one transaction's changes to the DRep totals. The
// per-account rows are written as the changes come, since a later change in
// the transaction reads them; the totals, which many accounts share, are
// applied once when the transaction ends.
type powerTx struct {
	s               *Store
	drep            bool
	deltas          map[drepRef]*powerDelta
	pending         map[pendingKey]int64
	expiring        map[expiringRef]*powerDelta
	expiringPending map[expiringPendingKey]int64
	// pool is set while the store keeps the pool stake rows, which pools and
	// dirty are the transaction's changes to.
	pool    bool
	pools   map[string]*poolDelta
	poolExp map[poolExpKey]*poolDelta
	dirty   map[string]struct{}
	// seq is the journal sequence the transaction began at, once known. It is
	// read only for a transaction that marks a credential dirty or appends to
	// the journal: reading it otherwise would make every write conflict with
	// each concurrent block apply, which advances it.
	seq      uint64
	seqKnown bool
}

// powerTxns maps an open write transaction to its powerTx, so the writers of
// the inputs, which are free functions of the transaction, find it.
var powerTxns sync.Map

func powerOf(txn *badger.Txn) *powerTx {
	if v, ok := powerTxns.Load(txn); ok {
		return v.(*powerTx) //nolint:forcetypeassert // only beginPower stores
	}
	return nil
}

// beginPower returns the powerTx for txn, or nil while the store keeps no
// DRep power rows.
func (s *Store) beginPower(txn *badger.Txn) (*powerTx, error) {
	if !s.powerEnabled() {
		return nil, nil
	}
	has := func(marker []byte) (bool, error) {
		if _, err := txn.Get(marker); err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}
	drep, err := has(drepPowerKey)
	if err != nil {
		return nil, err
	}
	pool, err := has(poolStakeKey)
	if err != nil || (!drep && !pool) {
		return nil, err
	}
	p := &powerTx{
		s:               s,
		drep:            drep,
		deltas:          make(map[drepRef]*powerDelta),
		pending:         make(map[pendingKey]int64),
		expiring:        make(map[expiringRef]*powerDelta),
		expiringPending: make(map[expiringPendingKey]int64),
	}
	if pool {
		p.pool = true
		p.pools = make(map[string]*poolDelta)
		p.poolExp = make(map[poolExpKey]*poolDelta)
		p.dirty = make(map[string]struct{})
	}
	return p, nil
}

// add moves the totals of the DRep d, and of its expiration row exp when
// that is nonzero.
func (p *powerTx) add(d drepRef, exp uint64, power, count int64) {
	e := p.deltas[d]
	if e == nil {
		e = &powerDelta{}
		p.deltas[d] = e
	}
	e.power += power
	e.count += count
	if exp == 0 {
		return
	}
	r := expiringRef{d, exp}
	x := p.expiring[r]
	if x == nil {
		x = &powerDelta{}
		p.expiring[r] = x
	}
	x.power += power
	x.count += count
}

func (p *powerTx) addPending(epoch uint64, d drepRef, exp uint64, amount int64) {
	if amount == 0 {
		return
	}
	p.pending[pendingKey{epoch, d}] += amount
	if exp != 0 {
		p.expiringPending[expiringPendingKey{epoch, expiringRef{d, exp}}] += amount
	}
}

func i64(v uint64) (int64, error) {
	if v > math.MaxInt64 {
		return 0, fmt.Errorf("badgerutxo: lovelace amount %d exceeds int64", v)
	}
	return int64(v), nil
}

// eachCredentialOutput calls fn with the epoch and amount of every reward
// output row of the credential (tag, key).
func eachCredentialOutput(
	txn *badger.Txn,
	tag uint8,
	key []byte,
	fn func(epoch, amount uint64) error,
) error {
	prefix := RewardCredentialPrefix(tag, key)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := txn.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) < len(prefix)+8 {
			return errors.New("badgerutxo: malformed reward output key")
		}
		epoch := binary.BigEndian.Uint64(k[len(prefix):])
		v, err := it.Item().ValueCopy(nil)
		if err != nil {
			return err
		}
		amount, _, _, err := DecodeRewardOutputValue(v)
		if err != nil {
			return err
		}
		if err := fn(epoch, amount); err != nil {
			return err
		}
	}
	return nil
}

// account follows a write of the account of (tag, key), which old is the
// row of when it had one and r is the new row of, or nil for a delete.
func (p *powerTx) account(
	txn *badger.Txn,
	tag uint8,
	key []byte,
	old, r *AccountRow,
) error {
	if p.pool {
		if err := p.poolAccount(txn, tag, key, old, r); err != nil {
			return err
		}
	}
	if !p.drep {
		return nil
	}
	return p.drepAccount(txn, tag, key, r)
}

func (p *powerTx) drepAccount(
	txn *badger.Txn,
	tag uint8,
	key []byte,
	r *AccountRow,
) error {
	c, had, err := getContribution(txn, tag, key)
	if err != nil {
		return err
	}
	delegates := r != nil && delegatesToDrep(*r)
	if had && delegates && c.drep.typ == r.DrepType &&
		c.drep.drep == string(r.Drep) && c.exp == r.ExpirationEpoch {
		if c.reward == r.Reward {
			return nil
		}
		next, err := i64(r.Reward)
		if err != nil {
			return err
		}
		prev, err := i64(c.reward)
		if err != nil {
			return err
		}
		p.add(c.drep, c.exp, next-prev, 0)
		c.reward = r.Reward
		return txn.Set(contribKey(tag, key), encodeContribution(c))
	}
	if had {
		if err := p.settle(txn, tag, key, c, -1); err != nil {
			return err
		}
		if err := txn.Delete(contribKey(tag, key)); err != nil {
			return err
		}
	}
	if !delegates {
		return nil
	}
	utxo, err := readUint64(txn, aggKey(p.s.stakeCodec.Key(tag, key)))
	if err != nil {
		return err
	}
	n := contribution{
		drep: drepRef{typ: r.DrepType, drep: string(r.Drep)}, utxo: utxo,
		reward: r.Reward, exp: r.ExpirationEpoch,
	}
	if err := p.settle(txn, tag, key, n, 1); err != nil {
		return err
	}
	return txn.Set(contribKey(tag, key), encodeContribution(n))
}

// settle adds (sign 1) or removes (sign -1) the contribution c of the account
// (tag, key) to its DRep's totals: its power and count, and its unfolded
// reward outputs.
func (p *powerTx) settle(
	txn *badger.Txn,
	tag uint8,
	key []byte,
	c contribution,
	sign int64,
) error {
	total, err := i64(c.total())
	if err != nil {
		return err
	}
	p.add(c.drep, c.exp, sign*total, sign)
	return eachCredentialOutput(txn, tag, key, func(epoch, amount uint64) error {
		a, err := i64(amount)
		if err != nil {
			return err
		}
		p.addPending(epoch, c.drep, c.exp, sign*a)
		return nil
	})
}

// sum follows a write of the stake sum under sumKey to next.
func (p *powerTx) sum(txn *badger.Txn, sumKey []byte, next uint64) error {
	if p.pool {
		if err := p.poolSum(txn, sumKey, next); err != nil {
			return err
		}
	}
	if !p.drep {
		return nil
	}
	tag, cred, ok := p.s.stakeCodec.Parse(sumKey)
	if !ok {
		return nil
	}
	c, had, err := getContribution(txn, tag, cred)
	if err != nil || !had || c.utxo == next {
		return err
	}
	n, err := i64(next)
	if err != nil {
		return err
	}
	prev, err := i64(c.utxo)
	if err != nil {
		return err
	}
	p.add(c.drep, c.exp, n-prev, 0)
	c.utxo = next
	return txn.Set(contribKey(tag, cred), encodeContribution(c))
}

// rewardOutput follows a write of the reward output row pk, which is deleted
// or set to a row holding amount.
func (p *powerTx) rewardOutput(
	txn *badger.Txn,
	pk []byte,
	amount uint64,
	present bool,
) error {
	if !p.drep {
		return nil
	}
	if len(pk) < 3 {
		return errors.New("badgerutxo: malformed reward output key")
	}
	tag, klen := pk[1], int(pk[2])
	if len(pk) < 3+klen+8 {
		return errors.New("badgerutxo: malformed reward output key")
	}
	key := pk[3 : 3+klen]
	epoch := binary.BigEndian.Uint64(pk[3+klen:])
	c, had, err := getContribution(txn, tag, key)
	if err != nil || !had {
		return err
	}
	var old uint64
	if v, ok, err := getRow(txn, pk); err != nil {
		return err
	} else if ok {
		if old, _, _, err = DecodeRewardOutputValue(v); err != nil {
			return err
		}
	}
	if !present {
		amount = 0
	}
	n, err := i64(amount)
	if err != nil {
		return err
	}
	o, err := i64(old)
	if err != nil {
		return err
	}
	p.addPending(epoch, c.drep, c.exp, n-o)
	return nil
}

// finish writes the transaction's totals, and audits them when asked.
func (p *powerTx) finish(txn *badger.Txn) error {
	if p.pool {
		if err := p.finishPool(txn); err != nil {
			return err
		}
	}
	for d, e := range p.deltas {
		if e.power == 0 && e.count == 0 {
			continue
		}
		k, err := drepPowerRowKey(d)
		if err != nil {
			return err
		}
		var power, count uint64
		if v, ok, err := getRow(txn, k); err != nil {
			return err
		} else if ok {
			if power, count, err = decodePower(v); err != nil {
				return err
			}
		}
		np, nc := int64(power)+e.power, int64(count)+e.count //nolint:gosec // lovelace and counts fit int64
		if np < 0 || nc < 0 {
			return fmt.Errorf(
				"badgerutxo: DRep %d/%x power would go negative", d.typ, d.drep,
			)
		}
		if nc == 0 {
			if np != 0 {
				return fmt.Errorf(
					"badgerutxo: DRep %d/%x keeps %d lovelace with no delegators",
					d.typ, d.drep, np,
				)
			}
			if err := txn.Delete(k); err != nil {
				return err
			}
			continue
		}
		if err := txn.Set(k, encodePower(uint64(np), uint64(nc))); err != nil {
			return err
		}
	}
	for pk, delta := range p.pending {
		if delta == 0 {
			continue
		}
		k, err := drepPendingRowKey(pk.epoch, pk.drep)
		if err != nil {
			return err
		}
		v, ok, err := getRow(txn, k)
		if err != nil {
			return err
		}
		var cur uint64
		if ok {
			if len(v) != 8 {
				return errors.New("badgerutxo: malformed DRep pending row")
			}
			cur = binary.BigEndian.Uint64(v)
		}
		next := int64(cur) + delta //nolint:gosec // lovelace fits int64
		if next < 0 {
			return fmt.Errorf(
				"badgerutxo: DRep %d/%x pending outputs of epoch %d would go negative",
				pk.drep.typ, pk.drep.drep, pk.epoch,
			)
		}
		if next == 0 {
			if err := txn.Delete(k); err != nil {
				return err
			}
			continue
		}
		if err := txn.Set(k, binary.BigEndian.AppendUint64(nil, uint64(next))); err != nil {
			return err
		}
	}
	return p.finishExpiring(txn)
}

// finishExpiring writes the transaction's changes to the expiration rows.
func (p *powerTx) finishExpiring(txn *badger.Txn) error {
	for r, e := range p.expiring {
		if e.power == 0 && e.count == 0 {
			continue
		}
		k, err := drepExpiringRowKey(r)
		if err != nil {
			return err
		}
		var power, count uint64
		if v, ok, err := getRow(txn, k); err != nil {
			return err
		} else if ok {
			if power, count, err = decodePower(v); err != nil {
				return err
			}
		}
		np, nc := int64(power)+e.power, int64(count)+e.count //nolint:gosec // lovelace and counts fit int64
		if np < 0 || nc < 0 || (nc == 0 && np != 0) {
			return fmt.Errorf(
				"badgerutxo: DRep %d/%x expiring at %d would hold %d lovelace for %d accounts",
				r.drep.typ, r.drep.drep, r.exp, np, nc,
			)
		}
		if nc == 0 {
			if err := txn.Delete(k); err != nil {
				return err
			}
			continue
		}
		if err := txn.Set(k, encodePower(uint64(np), uint64(nc))); err != nil {
			return err
		}
	}
	for pk, delta := range p.expiringPending {
		if delta == 0 {
			continue
		}
		k, err := drepExpiringPendingRowKey(pk)
		if err != nil {
			return err
		}
		v, ok, err := getRow(txn, k)
		if err != nil {
			return err
		}
		var cur uint64
		if ok {
			if len(v) != 8 {
				return errors.New("badgerutxo: malformed DRep expiring pending row")
			}
			cur = binary.BigEndian.Uint64(v)
		}
		next := int64(cur) + delta //nolint:gosec // lovelace fits int64
		if next < 0 {
			return fmt.Errorf(
				"badgerutxo: DRep %d/%x pending outputs of epoch %d expiring at %d would go negative",
				pk.ref.drep.typ, pk.ref.drep.drep, pk.epoch, pk.ref.exp,
			)
		}
		if next == 0 {
			if err := txn.Delete(k); err != nil {
				return err
			}
			continue
		}
		if err := txn.Set(k, binary.BigEndian.AppendUint64(nil, uint64(next))); err != nil {
			return err
		}
	}
	return nil
}

// powerState is DRep power computed from the account, sum and reward output
// rows alone.
type powerState struct {
	contribs        map[string]contribution // by credKey
	totals          map[drepRef]powerDelta
	pending         map[pendingKey]uint64
	expiring        map[expiringRef]powerDelta
	expiringPending map[expiringPendingKey]uint64
}

// recomputePower derives every DRep power row from the rows it is derived
// from, as txn sees them.
func (s *Store) recomputePower(
	txn *badger.Txn,
	progress func(accounts int),
) (*powerState, error) {
	st := &powerState{
		contribs:        make(map[string]contribution),
		totals:          make(map[drepRef]powerDelta),
		pending:         make(map[pendingKey]uint64),
		expiring:        make(map[expiringRef]powerDelta),
		expiringPending: make(map[expiringPendingKey]uint64),
	}
	seen := 0
	err := eachPrefix(txn, []byte{AccountTag}, func(k, v []byte) error {
		r, err := decodeAccount(k[1:], v)
		if err != nil {
			return err
		}
		if seen++; progress != nil && seen%powerProgressEvery == 0 {
			progress(seen)
		}
		if !delegatesToDrep(r) {
			return nil
		}
		utxo, err := readUint64(txn, aggKey(s.stakeCodec.Key(r.Tag, r.Key)))
		if err != nil {
			return err
		}
		c := contribution{
			drep: drepRef{typ: r.DrepType, drep: string(r.Drep)}, utxo: utxo,
			reward: r.Reward, exp: r.ExpirationEpoch,
		}
		total, err := i64(c.total())
		if err != nil {
			return err
		}
		st.contribs[string(k[1:])] = c
		t := st.totals[c.drep]
		t.power += total
		t.count++
		st.totals[c.drep] = t
		if c.exp != 0 {
			e := st.expiring[expiringRef{c.drep, c.exp}]
			e.power += total
			e.count++
			st.expiring[expiringRef{c.drep, c.exp}] = e
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = eachPrefix(txn, []byte{RewardOutputTag}, func(k, v []byte) error {
		ref, err := DecodeRewardOutputRowKey(k)
		if err != nil {
			return err
		}
		c, ok := st.contribs[string(credKey(ref.Tag, ref.Key))]
		if !ok {
			return nil
		}
		amount, _, _, err := DecodeRewardOutputValue(v)
		if err != nil {
			return err
		}
		st.pending[pendingKey{ref.Epoch, c.drep}] += amount
		if c.exp != 0 {
			st.expiringPending[expiringPendingKey{ref.Epoch, expiringRef{c.drep, c.exp}}] += amount
		}
		return nil
	})
	return st, err
}

// DRepPowerView reads the DRep power rows from one read transaction.
type DRepPowerView struct{ txn *badger.Txn }

// EpochAmount is the lovelace of an account's unfolded reward outputs of an
// epoch.
type EpochAmount struct{ Epoch, Amount uint64 }

// DRepContribution is what the rows say an account adds to its DRep.
type DRepContribution struct {
	Type uint8
	DRep []byte
	// Stake is the account's UTxO stake and reward balance.
	Stake uint64
	// Outputs are its unfolded reward outputs by epoch, credited or not.
	Outputs []EpochAmount
	// Expiration is the account's CIP-0163 expiration epoch, zero when unset.
	Expiration uint64
}

// ViewDRepPower runs fn over the DRep power rows as one read transaction sees
// them. ok is false, and fn is not called, when the store keeps no rows.
func (s *Store) ViewDRepPower(fn func(v *DRepPowerView) error) (ok bool, err error) {
	err = s.view(func(txn *badger.Txn) error {
		if _, err := txn.Get(drepPowerKey); err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return nil
			}
			return err
		}
		ok = true
		return fn(&DRepPowerView{txn: txn})
	})
	return ok, err
}

// Rounds returns the epochs with a credited round.
func (v *DRepPowerView) Rounds() ([]uint64, error) {
	var epochs []uint64
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Prefix = []byte{RewardRoundTag}
	it := v.txn.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) != 9 {
			return nil, errors.New("badgerutxo: malformed reward round key")
		}
		epochs = append(epochs, binary.BigEndian.Uint64(k[1:]))
	}
	return epochs, nil
}

// eachExpired calls fn with the value of every row under prefix, whose keys
// end in an 8-byte expiration epoch, with an expiration below expiryEpoch.
func (v *DRepPowerView) eachExpired(
	prefix []byte,
	expiryEpoch uint64,
	fn func(val []byte) error,
) error {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := v.txn.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) != len(prefix)+8 {
			return errors.New("badgerutxo: malformed DRep expiring key")
		}
		if binary.BigEndian.Uint64(k[len(prefix):]) >= expiryEpoch {
			return nil
		}
		val, err := it.Item().ValueCopy(nil)
		if err != nil {
			return err
		}
		if err := fn(val); err != nil {
			return err
		}
	}
	return nil
}

// Power returns the power and delegator count of the DRep of typ and
// credential drep: the totals plus the unfolded outputs of the credited
// rounds and of the extra epochs, which count as if credited. With
// expiryEpoch nonzero it counts only the accounts the CIP-0163 gate at that
// epoch leaves counted: those whose expiration is unset or not below it.
func (v *DRepPowerView) Power(
	typ uint8,
	drep []byte,
	extra []uint64,
	expiryEpoch uint64,
) (power, count uint64, err error) {
	d := drepRef{typ: typ, drep: string(drep)}
	pk, err := drepPowerRowKey(d)
	if err != nil {
		return 0, 0, err
	}
	if val, found, err := getRow(v.txn, pk); err != nil {
		return 0, 0, err
	} else if found {
		if power, count, err = decodePower(val); err != nil {
			return 0, 0, err
		}
	}
	if expiryEpoch > 1 {
		prefix, err := d.key(DRepExpiringTag)
		if err != nil {
			return 0, 0, err
		}
		err = v.eachExpired(prefix, expiryEpoch, func(val []byte) error {
			p, c, err := decodePower(val)
			if err != nil {
				return err
			}
			if p > power || c > count {
				return fmt.Errorf("badgerutxo: DRep %d/%x expired part exceeds its total", typ, drep)
			}
			power -= p
			count -= c
			return nil
		})
		if err != nil {
			return 0, 0, err
		}
	}
	epochs, err := v.Rounds()
	if err != nil {
		return 0, 0, err
	}
	seen := make(map[uint64]struct{}, len(epochs)+len(extra))
	for _, e := range append(epochs, extra...) {
		if _, dup := seen[e]; dup {
			continue
		}
		seen[e] = struct{}{}
		k, err := drepPendingRowKey(e, d)
		if err != nil {
			return 0, 0, err
		}
		val, found, err := getRow(v.txn, k)
		if err != nil {
			return 0, 0, err
		}
		if !found {
			continue
		}
		if len(val) != 8 {
			return 0, 0, errors.New("badgerutxo: malformed DRep pending row")
		}
		amount := binary.BigEndian.Uint64(val)
		if expiryEpoch > 1 {
			prefix, err := drepPendingPrefix(DRepExpiringPendingTag, e, d)
			if err != nil {
				return 0, 0, err
			}
			err = v.eachExpired(prefix, expiryEpoch, func(val []byte) error {
				if len(val) != 8 {
					return errors.New("badgerutxo: malformed DRep expiring pending row")
				}
				expired := binary.BigEndian.Uint64(val)
				if expired > amount {
					return fmt.Errorf("badgerutxo: DRep %d/%x expired outputs exceed its total", typ, drep)
				}
				amount -= expired
				return nil
			})
			if err != nil {
				return 0, 0, err
			}
		}
		if amount > math.MaxUint64-power {
			return 0, 0, fmt.Errorf("badgerutxo: DRep %d/%x power overflow", typ, drep)
		}
		power += amount
	}
	return power, count, nil
}

// Contribution returns what the rows say the account (tag, key) adds to the
// DRep it delegates to; ok is false when it contributes to none.
func (v *DRepPowerView) Contribution(
	tag uint8,
	key []byte,
) (DRepContribution, bool, error) {
	c, ok, err := getContribution(v.txn, tag, key)
	if err != nil || !ok {
		return DRepContribution{}, false, err
	}
	out := DRepContribution{
		Type: c.drep.typ, DRep: []byte(c.drep.drep), Stake: c.total(),
		Expiration: c.exp,
	}
	err = eachCredentialOutput(v.txn, tag, key, func(epoch, amount uint64) error {
		out.Outputs = append(out.Outputs, EpochAmount{epoch, amount})
		return nil
	})
	return out, true, err
}

// DRepPower returns the voting power of the DRep of typ and credential drep,
// empty for the AlwaysAbstain and AlwaysNoConfidence types, and how many
// active accounts delegate to it: their UTxO stake, reward balance and
// unfolded reward outputs of the credited rounds. ok is false when the store
// keeps no power rows, and the power must then be summed from the accounts.
func (s *Store) DRepPower(
	typ uint8,
	drep []byte,
) (power, count uint64, ok bool, err error) {
	ok, err = s.ViewDRepPower(func(v *DRepPowerView) error {
		var err error
		power, count, err = v.Power(typ, drep, nil, 0)
		return err
	})
	return power, count, ok, err
}

// invalidateDRepPower clears the marker and drops the power rows, for a load
// that replaces an input family without going through the writers.
func (s *Store) invalidateDRepPower() error {
	kept, err := s.hasMarker(drepPowerKey)
	if err != nil || !kept {
		return err
	}
	if err := s.update(func(txn *badger.Txn) error {
		return txn.Delete(drepPowerKey)
	}); err != nil {
		return err
	}
	return s.db.DropPrefix(drepPowerPrefixes...)
}

// drepPowerPrefixes are the families derived from the DRep power inputs.
var drepPowerPrefixes = [][]byte{
	{DRepPowerTag},
	{DRepContribTag},
	{DRepPendingTag},
	{DRepExpiringTag},
	{DRepExpiringPendingTag},
}

// EnsureDRepPower builds the DRep power rows from the accounts, stake sums
// and reward output rows when the store does not keep them, as an existing
// store lacks them until it opens, and when a load or bootstrap dropped them.
// It does nothing before the accounts are loaded, or without a stake key
// codec. The caller must not apply changes while it runs.
func (s *Store) EnsureDRepPower() error {
	if !s.powerEnabled() || s.snap != nil {
		return nil
	}
	kept, err := s.hasMarker(drepPowerKey)
	if err != nil || kept {
		return err
	}
	loaded, err := s.hasMarker(accountsKey)
	if err != nil || !loaded {
		return err
	}
	if err := s.db.DropPrefix(drepPowerPrefixes...); err != nil {
		return fmt.Errorf("badgerutxo: drop DRep power rows: %w", err)
	}
	wb := s.newWriteBatch()
	defer wb.Cancel()
	start := time.Now()
	s.logger().Info("building DRep voting power")
	err = s.view(func(txn *badger.Txn) error {
		st, err := s.recomputePower(txn, func(n int) {
			s.logger().Info("building DRep voting power", "accounts_scanned", n,
				"elapsed", time.Since(start).Round(time.Second))
		})
		if err != nil {
			return err
		}
		for k, c := range st.contribs {
			if err := wb.Set(
				append([]byte{DRepContribTag}, k...), encodeContribution(c),
			); err != nil {
				return err
			}
		}
		for d, t := range st.totals {
			k, err := drepPowerRowKey(d)
			if err != nil {
				return err
			}
			if err := wb.Set(k, encodePower(uint64(t.power), uint64(t.count))); err != nil { //nolint:gosec // lovelace and counts are not negative
				return err
			}
		}
		for pk, amount := range st.pending {
			k, err := drepPendingRowKey(pk.epoch, pk.drep)
			if err != nil {
				return err
			}
			if err := wb.Set(k, binary.BigEndian.AppendUint64(nil, amount)); err != nil {
				return err
			}
		}
		for r, t := range st.expiring {
			k, err := drepExpiringRowKey(r)
			if err != nil {
				return err
			}
			if err := wb.Set(k, encodePower(uint64(t.power), uint64(t.count))); err != nil { //nolint:gosec // lovelace and counts are not negative
				return err
			}
		}
		for pk, amount := range st.expiringPending {
			k, err := drepExpiringPendingRowKey(pk)
			if err != nil {
				return err
			}
			if err := wb.Set(k, binary.BigEndian.AppendUint64(nil, amount)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("badgerutxo: build DRep power rows: %w", err)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("badgerutxo: build DRep power rows: %w", err)
	}
	if err := s.update(func(txn *badger.Txn) error {
		if err := txn.Delete(legacyDRepPowerKey); err != nil {
			return err
		}
		return txn.Set(drepPowerKey, loadedMarker)
	}); err != nil {
		return err
	}
	s.logger().Info("built DRep voting power",
		"elapsed", time.Since(start).Round(time.Millisecond))
	return nil
}

// powerProgressEvery is how many accounts a build scans between progress
// lines.
const powerProgressEvery = 100_000

// WithLogger sets the logger a long rebuild reports progress to.
func WithLogger(l *slog.Logger) Option {
	return func(s *Store) { s.log = l }
}

func (s *Store) logger() *slog.Logger {
	if s.log == nil {
		return slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return s.log
}
