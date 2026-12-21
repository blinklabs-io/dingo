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
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/ledger/rewards"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"golang.org/x/crypto/blake2b"
)

type compactClient struct {
	basis      CompactBasis
	registered map[Credential]balance
	pools      map[PoolID]uint64
	spent      map[ref]struct{}
	created    map[ref]output
	last       uint64
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(buf []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(buf)
}

// VerifyCompact derives one Conway mark. The caller authenticates the
// exact checkpoint file and the first valid canonical header in the new
// epoch independently of the serving peer. No post-SNAP state is returned.
func VerifyCompact(
	ctx context.Context,
	checkpoint io.ReadSeeker,
	trusted, end Hash,
	link io.Reader,
) (Distribution, error) {
	var empty Distribution
	if trusted == (Hash{}) || end == (Hash{}) {
		return empty, ErrInvalid
	}
	// Authenticate before decoding variable-size metadata. Hash again
	// while consuming the file so a replacement cannot change the result.
	h, err := blake2b.New256(nil)
	if err != nil {
		return empty, err
	}
	if _, err := checkpoint.Seek(0, io.SeekStart); err != nil {
		return empty, err
	}
	src := contextReader{ctx, checkpoint}
	if _, err := io.Copy(h, src); err != nil {
		return empty, err
	}
	if Hash(h.Sum(nil)) != trusted {
		return empty, fmt.Errorf("%w: checkpoint digest", ErrInvalid)
	}
	h.Reset()
	if _, err := checkpoint.Seek(0, io.SeekStart); err != nil {
		return empty, err
	}
	r, closeFile, err := openStream(io.TeeReader(src, h))
	if err != nil {
		return empty, err
	}
	defer closeFile()
	var domain [len(compactDomain)]byte
	if _, err = io.ReadFull(r, domain[:]); err != nil {
		return empty, err
	}
	if string(domain[:]) != compactDomain {
		return empty, ErrInvalid
	}
	raw, err := r.ReadBytes('\n')
	if err != nil {
		return empty, err
	}
	c := compactClient{
		registered: make(map[Credential]balance),
		pools:      make(map[PoolID]uint64),
		spent:      make(map[ref]struct{}),
		created:    make(map[ref]output),
	}
	if err = json.Unmarshal(raw, &c.basis); err != nil {
		return empty, err
	}
	if err = c.basis.validate(); err != nil {
		return empty, err
	}
	for _, pool := range c.basis.Pools {
		if _, ok := c.pools[pool]; ok {
			return empty, ErrInvalid
		}
		c.pools[pool] = 0
	}
	if err = c.readAccounts(r); err != nil {
		return empty, fmt.Errorf("accounts: %w", err)
	}
	if err = c.applyLink(ctx, link, end); err != nil {
		return empty, err
	}
	if err = c.scanOutputs(r); err != nil {
		return empty, fmt.Errorf("outputs: %w", err)
	}
	if err = c.creditRewards(ctx, r); err != nil {
		return empty, fmt.Errorf("rewards: %w", err)
	}
	if err = endOfFile(r); err != nil {
		return empty, err
	}
	if Hash(h.Sum(nil)) != trusted {
		return empty, fmt.Errorf("%w: changed checkpoint", ErrInvalid)
	}
	for key, a := range c.registered {
		if err := c.count(key, a.amount); err != nil {
			return empty, err
		}
	}
	entries := make([]Entry, 0, len(c.pools))
	for id, v := range c.pools {
		entries = append(entries, Entry{Pool: id, Stake: v})
	}
	p := c.basis.At
	return Commit(
		Mark{Network: p.Network, Epoch: p.Target, Boundary: p.Start + p.Length},
		entries,
	)
}

func (c *compactClient) readAccounts(r *bufio.Reader) error {
	var row [37]byte
	for {
		tag, err := r.ReadByte()
		if err != nil {
			return err
		}
		if tag == endRows {
			return nil
		}
		if _, err = io.ReadFull(r, row[:]); err != nil {
			return err
		}
		key := Credential{Tag: tag, Hash: PoolID(row[:28])}
		if _, exists := c.registered[key]; exists || tag > 1 || row[36] > 1 {
			return ErrInvalid
		}
		a := balance{amount: order.Uint64(row[28:]), delegated: row[36] == 1}
		if a.delegated {
			if _, err = io.ReadFull(r, a.pool[:]); err != nil {
				return err
			}
		}
		c.registered[key] = a
	}
}

func (c *compactClient) applyLink(
	ctx context.Context,
	link io.Reader,
	end Hash,
) error {
	c.last = c.basis.At.Slot
	visit := func(slot uint64, crossing bool, b *blockProof, _ []byte) error {
		if crossing {
			return nil
		}
		c.last = slot
		_, err := safedecode.Guard(
			func() (struct{}, error) { return struct{}{}, eachCompactTx(b, c.apply) },
		)
		if err != nil {
			return fmt.Errorf("slot %d: %w", slot, err)
		}
		return nil
	}
	return readCompactLink(ctx, link, c.basis.At, end, visit)
}

func readCompactLink(
	ctx context.Context,
	link io.Reader,
	expected CompactPoint,
	end Hash,
	visit visitBlock,
) error {
	next, err := walkCompactLink(ctx, link, expected, visit)
	if err != nil {
		return err
	}
	if next.Header != end {
		return fmt.Errorf("%w: wrong compact endpoint", ErrInvalid)
	}
	return nil
}

func walkCompactLink(
	ctx context.Context,
	link io.Reader,
	expected CompactPoint,
	visit visitBlock,
) (CompactPoint, error) {
	r, closeLink, err := openStream(contextReader{ctx, link})
	if err != nil {
		return CompactPoint{}, err
	}
	defer closeLink()
	var domain [len(compactLinkDomain)]byte
	if _, err = io.ReadFull(r, domain[:]); err != nil {
		return CompactPoint{}, err
	}
	var at CompactPoint
	if err = binary.Read(r, order, &at); err != nil {
		return CompactPoint{}, err
	}
	if string(domain[:]) != compactLinkDomain || at != expected {
		return CompactPoint{}, fmt.Errorf("%w: wrong compact link", ErrInvalid)
	}
	profile, err := at.profile()
	if err != nil {
		return CompactPoint{}, err
	}
	next, err := walkInterval(ctx, r, at.Point, nil, visit, profile)
	if err != nil {
		return CompactPoint{}, err
	}
	at.Point = next
	at.Start += at.Length
	return at, nil
}

func eachCompactTx(
	b *blockProof,
	visit func(*ledger.ConwayTransaction) error,
) error {
	var bodies []ledger.ConwayTransactionBody
	if _, err := cbor.DecodeUntrustedExact(b.Bodies, &bodies); err != nil {
		return err
	}
	var indices []uint
	if _, err := cbor.DecodeUntrustedExact(b.Invalid, &indices); err != nil {
		return err
	}
	failed := make([]bool, len(bodies))
	for _, i := range indices {
		if i >= uint(len(bodies)) || failed[i] {
			return ErrInvalid
		}
		failed[i] = true
	}
	for i := range bodies {
		tx := ledger.ConwayTransaction{Body: bodies[i], TxIsValid: !failed[i]}
		if err := visit(&tx); err != nil {
			return fmt.Errorf("tx %d: %w", i, err)
		}
	}
	return nil
}

func (c *compactClient) apply(tx *ledger.ConwayTransaction) error {
	for _, in := range tx.Consumed() {
		k := ref{in.Id(), in.Index()}
		if _, ok := c.created[k]; ok {
			delete(c.created, k)
		} else {
			if _, duplicate := c.spent[k]; duplicate {
				return ErrInvalid
			}
			c.spent[k] = struct{}{}
		}
	}
	for _, u := range tx.Produced() {
		coin := u.Output.Amount()
		if coin == nil || !coin.IsUint64() {
			return ErrInvalid
		}
		addr := u.Output.Address()
		v := output{coin: coin.Uint64(), owner: Credential{Tag: NoStake}}
		if stake, ok := addr.StakeCredential(); ok {
			v.owner = credential(stake)
		}
		c.created[ref{u.Id.Id(), u.Id.Index()}] = v
	}
	if !tx.IsValid() {
		return nil
	}
	for addr, amount := range tx.Withdrawals() {
		cred, err := addr.RewardAccountCredential()
		if err != nil || amount == nil || !amount.IsUint64() {
			return ErrInvalid
		}
		key := credential(cred)
		a, ok := c.registered[key]
		if !ok || a.amount < amount.Uint64() {
			return errors.New("withdrawal exceeds spendable rewards")
		}
		a.amount -= amount.Uint64()
		c.registered[key] = a
	}
	for _, cert := range tx.Certificates() {
		if err := c.certificate(cert); err != nil {
			return err
		}
	}
	return nil
}

func (c *compactClient) certificate(cert common.Certificate) error {
	delegate := func(key common.Credential, pool common.PoolKeyHash) {
		k := credential(key)
		a := c.registered[k]
		a.pool, a.delegated = PoolID(pool), true
		c.registered[k] = a
	}
	switch v := cert.(type) {
	case *common.StakeRegistrationCertificate:
		c.registered[credential(v.StakeCredential)] = balance{}
	case *common.RegistrationCertificate:
		c.registered[credential(v.StakeCredential)] = balance{}
	case *common.VoteRegistrationDelegationCertificate:
		c.registered[credential(v.StakeCredential)] = balance{}
	case *common.DeregistrationCertificate:
		delete(c.registered, credential(v.StakeCredential))
	case *common.StakeDeregistrationCertificate:
		delete(c.registered, credential(v.StakeCredential))
	case *common.StakeDelegationCertificate:
		if v.StakeCredential == nil {
			return ErrInvalid
		}
		delegate(*v.StakeCredential, v.PoolKeyHash)
	case *common.StakeVoteDelegationCertificate:
		delegate(v.StakeCredential, v.PoolKeyHash)
	case *common.StakeRegistrationDelegationCertificate:
		delegate(v.StakeCredential, v.PoolKeyHash)
	case *common.StakeVoteRegistrationDelegationCertificate:
		delegate(v.StakeCredential, v.PoolKeyHash)
	case *common.PoolRegistrationCertificate:
		c.pools[PoolID(v.Operator)] = 0
	case *common.PoolRetirementCertificate, *common.VoteDelegationCertificate,
		*common.AuthCommitteeHotCertificate, *common.ResignCommitteeColdCertificate,
		*common.RegistrationDrepCertificate, *common.DeregistrationDrepCertificate, *common.UpdateDrepCertificate:
		// Retirement refunds and governance enactment follow SNAP.
	default:
		return fmt.Errorf("unsupported Conway certificate %T", cert)
	}
	return nil
}

func (c *compactClient) count(key Credential, coin uint64) error {
	a := c.registered[key]
	if !a.delegated {
		return nil
	}
	amount, ok := c.pools[a.pool]
	if !ok {
		return nil
	}
	total, err := add(amount, coin)
	if err == nil {
		c.pools[a.pool] = total
	}
	return err
}

// Delaying this join until after the last certificate lets us stream
// the old UTxOs once, even if a credential changes its pool repeatedly.
func (c *compactClient) scanOutputs(r *bufio.Reader) error {
	var row [72]byte
	var prev ref
	var seen bool
	for {
		tag, err := r.ReadByte()
		if err != nil {
			return err
		}
		if tag == endRows {
			break
		}
		if tag > NoStake {
			return ErrInvalid
		}
		n := 72
		if tag == NoStake {
			n = 44
		}
		if _, err = io.ReadFull(r, row[:n]); err != nil {
			return err
		}
		k := ref{Hash(row[:32]), order.Uint32(row[32:])}
		if seen && !refBefore(prev, k) {
			return ErrInvalid
		}
		prev, seen = k, true
		if _, spent := c.spent[k]; spent {
			delete(c.spent, k)
		} else if tag != NoStake {
			if err := c.count(Credential{tag, PoolID(row[44:])}, order.Uint64(row[36:])); err != nil {
				return err
			}
		}
	}
	if len(c.spent) != 0 {
		return errors.New("input missing from authenticated checkpoint")
	}
	for _, o := range c.created {
		if err := c.count(o.owner, o.coin); err != nil {
			return err
		}
	}
	c.created = nil
	c.spent = nil
	return nil
}

func (c *compactClient) creditRewards(ctx context.Context, r io.Reader) error {
	b := &c.basis
	pools := make([]rewards.Pool, len(b.Frozen))
	for i, p := range b.Frozen {
		_, ok := c.registered[p.Account]
		pools[i] = rewards.Pool{
			ID: rewards.PoolID(p.ID),
			RewardAccount: rewards.Credential{
				Tag:  p.Account.Tag,
				Hash: p.Account.Hash,
			},
			Margin:                  p.Margin,
			Pledge:                  p.Pledge,
			Cost:                    p.Cost,
			DelegatedStake:          p.Stake,
			OwnerStake:              p.OwnerStake,
			BlocksProduced:          p.Produced,
			TotalBlocks:             b.Blocks,
			RewardAccountRegistered: ok,
			RewardAccountEligible:   ok,
		}
	}
	params := b.parameters()
	var excluded uint64
	totals, base, err := rewards.CalculateBaseRewards(
		rewards.Pots{Reserves: b.Reserves, Treasury: b.Treasury, Fees: b.Fees},
		pools,
		b.Active,
		&excluded,
		params,
	)
	if err != nil {
		return err
	}
	// With no block strictly after the stability window RUPD did not
	// start. Still consume and authenticate the complete checkpoint.
	pay := c.last-b.At.Start > b.Window && !totals.Degenerate
	var effective, unspendable uint64
	var row [37]byte
	for i, p := range pools {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.Owners = make(map[rewards.Credential]struct{})
		var stake uint64
		for range b.Frozen[i].Members {
			if _, err := io.ReadFull(r, row[:]); err != nil {
				return err
			}
			key := Credential{row[0] & 0x7f, PoolID(row[1:29])}
			amount := order.Uint64(row[29:])
			if key.Tag > 1 || amount > p.DelegatedStake-stake {
				return ErrInvalid
			}
			stake += amount
			if !pay {
				continue
			}
			id := rewards.Credential{Tag: key.Tag, Hash: key.Hash}
			_, ok := c.registered[key]
			if row[0]&0x80 != 0 {
				p.Owners[id] = struct{}{}
			}
			p.Delegators = append(
				p.Delegators,
				rewards.Delegator{
					Credential: id,
					Stake:      amount,
					Registered: ok,
					Eligible:   ok,
				},
			)
		}
		if stake != p.DelegatedStake {
			return ErrInvalid
		}
		if !pay {
			continue
		}
		pr, ok := base[p.ID]
		if !ok || pr.LeaderRewardDeficit != 0 {
			return errors.New("unsupported pool reward result")
		}
		result, err := rewards.ApplyPoolMemberRewards(p, pr, params)
		if err != nil {
			return err
		}
		if result.Accounted > pr.PoolReward {
			return ErrInvalid
		}
		effective, err = add(effective, result.Effective)
		if err != nil {
			return err
		}
		unspendable, err = add(unspendable, result.Unspendable)
		if err != nil {
			return err
		}
		for _, reward := range result.Rewards {
			if reward.Spendable {
				if err := c.count(Credential{Tag: reward.Credential.Tag, Hash: reward.Credential.Hash}, reward.Amount); err != nil {
					return err
				}
			}
		}
	}
	if pay {
		_, _, err = rewards.ReconcileRoundTotals(totals, effective, unspendable)
	}
	return err
}
