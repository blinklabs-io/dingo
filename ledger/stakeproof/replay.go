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

package stakeproof

import (
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"golang.org/x/crypto/blake2b"
)

type output struct {
	owner   Credential
	coin    uint64
	pointer *common.AddressPayloadPointer
}

type replay struct {
	history  *shelleyHistory
	mark     Mark
	state    *trie
	pools    map[PoolID]bucket
	accounts map[Credential]*balance
	created  map[ref]output
	pointers map[common.AddressPayloadPointer]Credential
	mir      map[Credential]uint64
}

func newReplay(cp *checkpoint, m Mark) *replay {
	r := &replay{
		mark: m, state: cp.state, pools: make(map[PoolID]bucket),
		accounts: make(map[Credential]*balance), created: make(map[ref]output),
		pointers: make(map[common.AddressPayloadPointer]Credential),
		mir:      make(map[Credential]uint64),
	}
	for _, p := range cp.buckets {
		r.pools[p.Pool] = p
	}
	return r
}

func credential(c common.Credential) Credential {
	// The ledger decoder accepts only key (0) and script (1).
	return Credential{Tag: uint8(c.CredType), Hash: c.Credential} //nolint:gosec
}

// Remove each touched credential's old contribution once. At SNAP we
// add its entire final balance to its final delegation. This also covers
// redelegations with no UTxO change.
func (r *replay) account(owner Credential) (*balance, error) {
	if a := r.accounts[owner]; a != nil {
		return a, nil
	}
	v, err := r.state.lookup(owner.key())
	if err != nil {
		return nil, err
	}
	a := &balance{
		amount:    order.Uint64(v[:]),
		pool:      PoolID(v[9:]),
		delegated: v[8] == 1,
	}
	if a.delegated {
		p := r.pools[a.pool]
		if p.Stake < a.amount {
			return nil, ErrInvalid
		}
		p.Stake -= a.amount
		r.pools[a.pool] = p
	}
	r.accounts[owner] = a
	return a, nil
}

func (r *replay) change(owner Credential, coin uint64, credit bool) error {
	a, err := r.account(owner)
	if err != nil {
		return err
	}
	if credit {
		a.amount, err = add(a.amount, coin)
		return err
	}
	if coin > a.amount {
		return errors.New("stake underflow")
	}
	a.amount -= coin
	return nil
}

func (r *replay) spend(in common.TransactionInput) error {
	k := ref{in.Id(), in.Index()}
	if o, ok := r.created[k]; ok {
		delete(r.created, k)
		if o.pointer != nil {
			return nil
		}
		return r.change(o.owner, o.coin, false)
	}
	v, err := r.state.lookup(k.key())
	if err != nil {
		return err
	}
	coin := order.Uint64(v[:])
	if coin == 0 {
		return nil
	}
	return r.change(Credential{v[8], PoolID(v[9:])}, coin, false)
}

func (r *replay) isShelley() bool {
	return r.mark.Epoch == 209 || r.history != nil
}

func (r *replay) produce(k ref, o common.TransactionOutput) error {
	addr := o.Address()
	amount := o.Amount()
	if amount == nil || !amount.IsUint64() {
		return ErrInvalid
	}
	coin := amount.Uint64()
	if c, ok := addr.StakeCredential(); ok {
		owner := credential(c)
		r.created[k] = output{owner: owner, coin: coin}
		return r.change(owner, coin, true)
	}
	if ptr, ok := addr.StakingPayload().(common.AddressPayloadPointer); ok &&
		r.isShelley() {
		// A pointer may precede its registration. Resolve live pointers at SNAP.
		r.created[k] = output{pointer: &ptr, coin: coin}
	}
	return nil
}

func (r *replay) delegate(
	c common.Credential,
	id common.PoolKeyHash,
	active bool,
) error {
	a, err := r.account(credential(c))
	if err != nil {
		return err
	}
	a.pool = PoolID(id)
	a.delegated = active
	return nil
}

func (r *replay) certificate(
	cert common.Certificate,
	pos common.AddressPayloadPointer,
) error {
	if r.history != nil {
		r.history.observe(cert)
	}
	switch c := cert.(type) {
	case *common.StakeRegistrationCertificate:
		if r.isShelley() {
			r.pointers[pos] = credential(c.StakeCredential)
		}
	case *common.StakeDeregistrationCertificate:
		owner := credential(c.StakeCredential)
		for ptr, key := range r.pointers {
			if key == owner {
				delete(r.pointers, ptr)
			}
		}
		return r.delegate(c.StakeCredential, common.PoolKeyHash{}, false)
	case *common.DeregistrationCertificate:
		return r.delegate(c.StakeCredential, common.PoolKeyHash{}, false)
	case *common.StakeDelegationCertificate:
		if c.StakeCredential == nil {
			return ErrInvalid
		}
		return r.delegate(*c.StakeCredential, c.PoolKeyHash, true)
	case *common.StakeVoteDelegationCertificate:
		return r.delegate(c.StakeCredential, c.PoolKeyHash, true)
	case *common.StakeRegistrationDelegationCertificate:
		return r.delegate(c.StakeCredential, c.PoolKeyHash, true)
	case *common.StakeVoteRegistrationDelegationCertificate:
		return r.delegate(c.StakeCredential, c.PoolKeyHash, true)
	case *common.PoolRegistrationCertificate:
		id := PoolID(c.Operator)
		p := r.pools[id]
		p.Pool = id
		p.Active = 1
		r.pools[id] = p
	case *common.MoveInstantaneousRewardsCertificate:
		// In epoch 208 all MIRs are funded from reserves. Pre-Alonzo a
		// later certificate replaces an earlier amount for the credential.
		if !r.isShelley() || c.Reward.Source != 0 || c.Reward.Rewards == nil {
			return errors.New("unsupported MIR")
		}
		for key, v := range c.Reward.Rewards {
			if v == nil || !v.IsUint64() {
				return ErrInvalid
			}
			r.mir[credential(*key)] = v.Uint64()
		}
	case *common.PoolRetirementCertificate:
	// Shelley and Conway reap after SNAP. A retirement cannot take
	// effect in the epoch in which it is submitted.
	case *common.GenesisKeyDelegationCertificate, *common.RegistrationCertificate,
		*common.VoteDelegationCertificate, *common.VoteRegistrationDelegationCertificate,
		*common.AuthCommitteeHotCertificate, *common.ResignCommitteeColdCertificate,
		*common.RegistrationDrepCertificate, *common.DeregistrationDrepCertificate, *common.UpdateDrepCertificate:
	default:
		return fmt.Errorf("unsupported certificate %T", cert)
	}
	return nil
}

func (r *replay) apply(
	slot, index uint64,
	id Hash,
	tx common.TransactionBody,
	invalid bool,
) error {
	inputs := tx.Inputs()
	if invalid {
		inputs = tx.Collateral()
	}
	for _, in := range inputs {
		if err := r.spend(in); err != nil {
			return err
		}
	}
	outputs := tx.Outputs()
	if invalid {
		if ret := tx.CollateralReturn(); ret != nil {
			// There are fewer outputs than bytes in a bounded block.
			return r.produce(ref{id, uint32(len(outputs))}, ret) //nolint:gosec
		}
		return nil
	}
	for i, o := range outputs {
		if err := r.produce(ref{id, uint32(i)}, o); err != nil {
			return err
		}
	}
	for addr, v := range tx.Withdrawals() {
		owner, err := addr.RewardAccountCredential()
		if err != nil || v == nil || !v.IsUint64() {
			return ErrInvalid
		}
		if err := r.change(credential(owner), v.Uint64(), false); err != nil {
			return err
		}
	}
	for i, c := range tx.Certificates() {
		pos := common.AddressPayloadPointer{
			Slot:      slot,
			TxIndex:   index,
			CertIndex: uint64(i),
		}
		if err := r.certificate(c, pos); err != nil {
			return err
		}
	}
	return nil
}

func (r *replay) block(slot uint64, bodies, invalid []byte) error {
	var txs []cbor.RawMessage
	if _, err := cbor.DecodeUntrustedExact(bodies, &txs); err != nil {
		return err
	}
	typ := uint(ledger.TxTypeShelley)
	var indices []uint
	if !r.isShelley() {
		typ = ledger.TxTypeConway
		if _, err := cbor.DecodeUntrustedExact(invalid, &indices); err != nil {
			return err
		}
	}
	bad := make([]bool, len(txs))
	for _, i := range indices {
		if i >= uint(len(txs)) || bad[i] {
			return ErrInvalid
		}
		bad[i] = true
	}
	for i, raw := range txs {
		tx, err := safedecode.Guard(func() (ledger.TransactionBody, error) {
			return ledger.NewTransactionBodyFromCbor(typ, raw)
		})
		if err != nil {
			return err
		}
		if err := r.apply(slot, uint64(i), blake2b.Sum256(raw), tx, bad[i]); err != nil {
			return fmt.Errorf("tx %d: %w", i, err)
		}
	}
	return nil
}

func (r *replay) finish() (Distribution, error) {
	if r.mark.Epoch == 209 {
		for _, o := range r.created {
			if o.pointer == nil {
				continue
			}
			if key, ok := r.pointers[*o.pointer]; ok {
				if err := r.change(key, o.coin, true); err != nil {
					return Distribution{}, err
				}
			}
		}
		// An unregistered credential cannot be delegated, so credits to
		// such credentials cannot contribute to a pool.
		for key, coin := range r.mir {
			if err := r.change(key, coin, true); err != nil {
				return Distribution{}, err
			}
		}
	}
	for _, a := range r.accounts {
		if !a.delegated {
			continue
		}
		p := r.pools[a.pool]
		var err error
		p.Stake, err = add(p.Stake, a.amount)
		if err != nil {
			return Distribution{}, err
		}
		r.pools[a.pool] = p
	}
	return r.distribution()
}

func (r *replay) distribution() (Distribution, error) {
	rows := make([]Entry, 0, len(r.pools))
	for id, p := range r.pools {
		if p.Active == 1 {
			rows = append(rows, Entry{Pool: id, Stake: p.Stake})
		}
	}
	return Commit(r.mark, rows)
}
