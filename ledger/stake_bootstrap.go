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

package ledger

import (
	"context"
	"errors"
	"math"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
)

// StakeProofBootstrap projects one pinned Conway ledger into the inputs
// needed to prove its next mark. This expensive export is never part of
// block application. The caller must already trust the ledger being exported.
func (ls *LedgerState) StakeProofBootstrap(
	ctx context.Context,
) (*stakeproof.Bootstrap, error) {
	return ls.stakeProofProjection(ctx, nil)
}

// PrepareStakeProver streams the live projection directly into a prover.
// The pinned ledger view is released before sorting and hashing the index.
// Passing an earlier prover permits reuse of unchanged subtree hashes.
func (ls *LedgerState) PrepareStakeProver(
	ctx context.Context,
	previous *stakeproof.Prover,
) (*stakeproof.Prover, error) {
	builder := stakeproof.NewBuilder(0, 0)
	b, err := ls.stakeProofProjection(ctx, builder)
	if err != nil {
		return nil, err
	}
	return builder.Prepare(b.Point, b.Pools, previous)
}

func (ls *LedgerState) stakeProofProjection(
	ctx context.Context,
	builder *stakeproof.Builder,
) (*stakeproof.Bootstrap, error) {
	cfg := ls.config.CardanoNodeConfig
	if cfg == nil || cfg.ShelleyGenesis() == nil ||
		cfg.ShelleyGenesis().NetworkMagic != 764824073 ||
		ls.config.DelegatorInactivityEnabled ||
		ls.config.PledgeLeverageEnabled ||
		ls.config.FullPotRewardsEnabled {
		return nil, errors.New(
			"stake transition requires standard mainnet rules",
		)
	}
	view, err := ls.AcquireQueryView(ctx, QueryPoint{})
	if err != nil {
		return nil, err
	}
	defer view.Close()
	txn := view.txn
	db := ls.ledgerDBContext(ctx)
	epoch, err := db.GetLatestEpoch(txn)
	if err != nil {
		return nil, err
	}
	if epoch == nil || epoch.EraId != gledger.EraIdConway {
		return nil, errors.New("expected a Conway ledger")
	}
	tip, err := db.GetTip(txn)
	if err != nil {
		return nil, err
	}
	boundary := epoch.StartSlot + uint64(epoch.LengthInSlots)
	if len(tip.Point.Hash) != 32 || tip.Point.Slot < epoch.StartSlot ||
		tip.Point.Slot >= boundary {
		return nil, errors.New("tip outside checkpoint epoch")
	}
	b := &stakeproof.Bootstrap{Point: stakeproof.Point{
		Target: epoch.EpochId + 1, Slot: tip.Point.Slot, Header: stakeproof.Hash(tip.Point.Hash),
	}}
	// The Conway reward update uses the previous performance epoch and
	// frozen reward basis. Spendability is checked at the next boundary,
	// so include amounts even for accounts currently deregistered.
	app, ok, err := ls.engine().
		CalculateStakeRewardApplication(ctx, txn, b.Target, b.Slot, boundary, false)
	if err != nil {
		return nil, err
	}
	if !ok || app == nil {
		return nil, errors.New("reward basis unavailable")
	}
	pending := make(map[stakeproof.Credential]uint64, len(app.AccountOutputs))
	for _, o := range app.AccountOutputs {
		if len(o.StakingKey) != 28 {
			return nil, errors.New("invalid reward credential")
		}
		key := stakeproof.Credential{
			Tag:  o.CredentialTag,
			Hash: stakeproof.PoolID(o.StakingKey),
		}
		amount, overflow := epochengine.AddRewardUint64(
			pending[key],
			uint64(o.Amount),
		)
		if overflow {
			return nil, errors.New("reward overflow")
		}
		pending[key] = amount
	}
	pools, err := db.GetActivePoolKeyHashes(ctx, txn)
	if err != nil {
		return nil, err
	}
	for _, id := range pools {
		if len(id) != 28 {
			return nil, errors.New("invalid registered pool")
		}
		b.Pools = append(b.Pools, stakeproof.PoolID(id))
	}
	set, ok := ls.readSet(txn).(stakeProjectionSet)
	if !ok || ls.pinOf(txn) == nil {
		return nil, errors.New("ledger checkpoint unavailable")
	}
	account := func(row stakeproof.Account) error {
		if builder != nil {
			return builder.AddAccount(row)
		}
		b.Accounts = append(b.Accounts, row)
		return nil
	}
	err = ls.eachStakeAccount(
		ctx,
		txn,
		set,
		func(row stakeproof.Account) error {
			row.Pending = pending[row.Owner]
			delete(pending, row.Owner)
			return account(row)
		},
	)
	if err != nil {
		return nil, err
	}
	for key, amount := range pending {
		if err := account(stakeproof.Account{Owner: key, Pending: amount}); err != nil {
			return nil, err
		}
	}
	if counter, ok := set.(interface{ Count() (uint64, error) }); builder != nil &&
		ok {
		n, err := counter.Count()
		if err != nil {
			return nil, err
		}
		if n > math.MaxInt {
			return nil, errors.New("invalid output count")
		}
		builder.ReserveOutputs(int(n))
	}
	err = eachStakeOutput(
		ctx,
		set,
		false,
		func(output stakeproof.Output) error {
			if builder != nil {
				return builder.AddOutput(output)
			}
			b.Outputs = append(b.Outputs, output)
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return b, nil
}

type stakeProjectionSet interface {
	UtxoSetIterator
	Accounts(func(*models.Account) error) error
}

func (ls *LedgerState) eachStakeAccount(
	ctx context.Context,
	txn ledgerdb.Txn,
	set stakeProjectionSet,
	account func(stakeproof.Account) error,
) error {
	return set.Accounts(func(a *models.Account) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !a.Active {
			return nil
		}
		if len(a.StakingKey) != 28 {
			return errors.New("invalid account key")
		}
		key := stakeproof.Credential{
			Tag:  a.CredentialTag,
			Hash: stakeproof.PoolID(a.StakingKey),
		}
		// Applied but not yet folded credits are already part of the balance.
		credit, err := ls.pendingRewardCredit(
			txn,
			a.CredentialTag,
			a.StakingKey,
		)
		if err != nil {
			return err
		}
		rewards, overflow := epochengine.AddRewardUint64(
			uint64(a.Reward),
			credit,
		)
		if overflow {
			return errors.New("reward balance overflow")
		}
		row := stakeproof.Account{
			Owner:   key,
			Rewards: rewards,
		}
		if len(a.Pool) != 0 {
			if len(a.Pool) != 28 {
				return errors.New("invalid delegated pool")
			}
			pool := stakeproof.PoolID(a.Pool)
			row.Pool = &pool
		}
		return account(row)
	})
}

func eachStakeOutput(
	ctx context.Context,
	set stakeProjectionSet,
	includeAll bool,
	yield func(stakeproof.Output) error,
) error {
	return set.EachUtxo(func(id []byte, index uint32, raw []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		o, err := safedecode.Guard(func() (gledger.TransactionOutput, error) {
			return gledger.NewTransactionOutputFromCbor(raw)
		})
		if err != nil {
			return err
		}
		addr := o.Address()
		c, ok := addr.StakeCredential()
		if !ok && !includeAll {
			return nil
		}
		amount := o.Amount()
		if len(id) != 32 || amount == nil ||
			!amount.IsUint64() {
			return errors.New("invalid live output")
		}
		if amount.Sign() == 0 && !includeAll {
			return nil
		}
		owner := stakeproof.Credential{Tag: stakeproof.NoStake}
		if ok {
			if c.CredType > 1 {
				return errors.New("invalid stake credential")
			}
			owner = stakeproof.Credential{
				Tag:  uint8(c.CredType),
				Hash: c.Credential,
			}
		}
		return yield(
			stakeproof.Output{
				Tx:    stakeproof.Hash(id),
				Index: index,
				Coin:  amount.Uint64(),
				Owner: owner,
			},
		)
	})
}
