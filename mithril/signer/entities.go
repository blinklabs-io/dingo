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

package signer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"

	"github.com/blinklabs-io/dingo/mithril"
)

// immutableChunksPerRound bounds the chunks one round reads for the first
// time, so hashing a long ImmutableDB does not delay the other signatures.
const immutableChunksPerRound = 100

// signingEntity is one round the aggregator has open for signature.
type signingEntity struct {
	kind   string
	entity mithril.SignedEntityType
	// beacon tells the rounds of one kind apart.
	beacon string
	// parts returns the message parts that certify the entity's content,
	// nil for an entity whose message has none of its own.
	parts func(context.Context) (map[string]string, error)
}

func newSigningEntity(
	kind string,
	entity mithril.SignedEntityType,
	parts func(context.Context) (map[string]string, error),
) (signingEntity, error) {
	beacon, err := json.Marshal(entity)
	if err != nil {
		return signingEntity{}, fmt.Errorf("encode %s beacon: %w", kind, err)
	}
	return signingEntity{
		kind: kind, entity: entity, beacon: string(beacon), parts: parts,
	}, nil
}

// pendingEntities returns the entities of the epoch the signer has not signed,
// the Mithril stake distribution first. The others are signed only when the
// aggregator enables them and the node has the data to compute them. An error
// may come with the entities that could still be determined.
func (s *Signer) pendingEntities(
	ctx context.Context,
	epoch uint64,
) ([]signingEntity, error) {
	var (
		pending []signingEntity
		errs    []error
	)
	add := func(
		kind string,
		entity mithril.SignedEntityType,
		parts func(context.Context) (map[string]string, error),
	) {
		e, err := newSigningEntity(kind, entity, parts)
		if err != nil {
			errs = append(errs, err)
			return
		}
		if !s.progress.isSigned(e.kind, e.beacon) {
			pending = append(pending, e)
		}
	}
	add(
		mithril.SignedEntityKindMithrilStakeDistribution,
		mithril.MithrilStakeDistributionEntityType(epoch),
		nil,
	)
	if epoch == 0 || s.cfg.ChainTip == nil {
		return pending, errors.Join(errs...)
	}
	// Signers read which types are open from the previous epoch's
	// configuration.
	config, err := s.cfg.Client.GetProtocolConfiguration(ctx, epoch-1)
	if err != nil {
		var statusErr *mithril.HTTPStatusError
		if !errors.As(err, &statusErr) ||
			statusErr.StatusCode != http.StatusNotFound {
			errs = append(errs, err)
		}
		return pending, errors.Join(errs...)
	}
	enabled := func(kind string) bool {
		return slices.Contains(config.AvailableSignedEntityTypes, kind)
	}
	tipEpoch, tipBlock, err := s.cfg.ChainTip()
	if err != nil {
		errs = append(errs, fmt.Errorf("read the chain tip: %w", err))
		return pending, errors.Join(errs...)
	}
	// A node that has not reached the aggregator's epoch does not hold what
	// its rounds certify.
	if tipEpoch != epoch {
		s.cfg.Logger.Debug(
			"mithril signer waiting for the node to reach the signing epoch",
			"component", "mithril-signer",
			"epoch", epoch,
			"tip_epoch", tipEpoch,
		)
		return pending, errors.Join(errs...)
	}
	if s.cfg.StakeDistribution != nil &&
		enabled(mithril.SignedEntityKindCardanoStakeDistribution) {
		// The distribution certified for epoch e is the one that elects
		// leaders in epoch e+2.
		add(
			mithril.SignedEntityKindCardanoStakeDistribution,
			mithril.CardanoStakeDistributionEntityType(epoch-1),
			s.stakeDistributionParts(epoch-1),
		)
	}
	if s.cfg.ImmutableDir != nil &&
		enabled(mithril.SignedEntityKindCardanoDatabase) {
		if dir, ok := s.cfg.ImmutableDir(); ok {
			number, ok, err := mithril.LastCompletedImmutable(dir)
			if err != nil {
				errs = append(errs, err)
			} else if ok {
				add(
					mithril.SignedEntityKindCardanoDatabase,
					mithril.CardanoDatabaseEntityType(epoch, number),
					s.databaseParts(dir, number),
				)
			}
		}
	}
	signing := config.CardanoTransactionsSigningConfig
	if s.cfg.TransactionsRoot != nil && signing != nil &&
		enabled(mithril.SignedEntityKindCardanoTransactions) {
		if block, ok := signing.Beacon(tipBlock); ok {
			add(
				mithril.SignedEntityKindCardanoTransactions,
				mithril.CardanoTransactionsEntityType(epoch, block),
				s.transactionsParts(block),
			)
		}
	}
	return pending, errors.Join(errs...)
}

func (s *Signer) stakeDistributionParts(
	epoch uint64,
) func(context.Context) (map[string]string, error) {
	return func(context.Context) (map[string]string, error) {
		stakes, err := s.cfg.StakeDistribution(epoch + 2)
		if err != nil {
			return nil, err
		}
		root, err := mithril.CardanoStakeDistributionRoot(stakes)
		if err != nil {
			return nil, err
		}
		return map[string]string{
			"cardano_stake_distribution_epoch": strconv.FormatUint(
				epoch, 10,
			),
			"cardano_stake_distribution_merkle_root": root,
		}, nil
	}
}

func (s *Signer) databaseParts(
	dir string,
	number uint64,
) func(context.Context) (map[string]string, error) {
	return func(ctx context.Context) (map[string]string, error) {
		root, err := s.immutables.CardanoDatabaseRoot(
			ctx, dir, number, immutableChunksPerRound,
		)
		if err != nil {
			return nil, err
		}
		return map[string]string{"cardano_database_merkle_root": root}, nil
	}
}

func (s *Signer) transactionsParts(
	block uint64,
) func(context.Context) (map[string]string, error) {
	return func(ctx context.Context) (map[string]string, error) {
		root, err := s.cfg.TransactionsRoot(ctx, block)
		if err != nil {
			return nil, err
		}
		return map[string]string{
			"cardano_transactions_merkle_root": root,
			"latest_block_number":              strconv.FormatUint(block, 10),
		}, nil
	}
}
