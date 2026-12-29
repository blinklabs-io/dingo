// Copyright 2025 Blink Labs Software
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

package utxorpc

import (
	"context"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/dingo/mempool"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// UtxorpcLedgerState is the subset of ledger.LedgerState needed by the UTxO
// RPC server. Using this interface keeps the server and service handlers free
// of a direct *ledger.LedgerState dependency.
type UtxorpcLedgerState interface {
	BlockTransactions(ctx context.Context, block models.Block) ([]lcommon.Transaction, error)
	BlockByHash(ctx context.Context, hash []byte) (models.Block, error)
	// BlockByHashIncludingRolledBack also finds blocks a primary-chain
	// rollback has already removed from the database.
	BlockByHashIncludingRolledBack(
		ctx context.Context,
		hash []byte,
	) (models.Block, error)
	// BlockNumberAtPoint returns the primary chain's block number at point
	// from retained metadata, so it answers after the block body expired.
	BlockNumberAtPoint(point ocommon.Point) (uint64, error)
	CardanoNodeConfig() *cardano.CardanoNodeConfig
	// OldestRetainedSlot returns the slot of the oldest block whose body is
	// still stored, with ok=false when that is not known. It does no I/O.
	OldestRetainedSlot() (slot uint64, ok bool)
	EvaluateTxContext(
		ctx context.Context,
		tx lcommon.Transaction,
	) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error)
	// ImportedLedgerStateBoundarySlot returns the slot below which the
	// ledger applied no block, as ledger.LedgerState documents, or 0.
	ImportedLedgerStateBoundarySlot() uint64
	ExistingTransactionHashes(
		ctx context.Context,
		hashes [][]byte,
	) ([][]byte, error)
	GetBlock(point ocommon.Point) (models.Block, error)
	// GetBlockContext is GetBlock under the caller's context.
	GetBlockContext(
		ctx context.Context,
		point ocommon.Point,
	) (models.Block, error)
	GetChainFromPointContext(
		ctx context.Context,
		point ocommon.Point,
		inclusive bool,
	) (*chain.ChainIterator, error)
	GetCurrentPParams() lcommon.ProtocolParameters
	// CurrentPParamsForReportingAndTip returns the reported protocol
	// parameters and the ledger tip from one snapshot of the ledger. The
	// parameters are nil while the ledger is in a Byron prefix, which has
	// none.
	CurrentPParamsForReportingAndTip() (
		lcommon.ProtocolParameters,
		ochainsync.Tip,
	)
	GetEpochs() ([]models.Epoch, error)
	// NextEraStart returns the era after the current one and the bound it
	// starts at, with ok=false while the transition into it is not known.
	NextEraStart(
		ctx context.Context,
	) (eraID uint, start hardfork.Bound, ok bool, err error)
	GetFirstIntersectPoint(
		ctx context.Context,
		points []ocommon.Point,
	) (*ocommon.Point, error)
	GetPParamsForEpoch(
		epoch uint64,
		era eras.EraDesc,
	) (lcommon.ProtocolParameters, error)
	// PoolStakeDistributionBounded reports the active stake distribution
	// across at most maxPools block-producing pools. A nil filter asks for
	// every pool; see the method on ledger.LedgerState for why an empty non-nil
	// filter differs. at is the zero value and txn is nil here -- this RPC
	// handler always answers live, never pinned.
	PoolStakeDistributionBounded(
		ctx context.Context,
		poolFilter []lcommon.PoolKeyHash,
		at ledger.QueryPoint,
		txn ledgerdb.Txn,
		maxPools int,
	) (*ledger.PoolStakeDistribution, error)
	// PrimaryChainTip is the tip of the chain FollowTip's iterator reads. It
	// can be ahead of Tip while the ledger is still applying blocks.
	PrimaryChainTip() ochainsync.Tip
	// SecurityParam is the configured security parameter k, the deepest
	// rollback a chain follower can be asked to undo.
	SecurityParam() int
	SlotToTime(slot uint64) (time.Time, error)
	SystemStart() (time.Time, error)
	Tip() ochainsync.Tip
	// VisibleTip is Tip, except during a fork switch, when it is the tip from
	// before the switch until the fork's blocks are applied.
	VisibleTip() ochainsync.Tip
	// SettledTip is Tip, read once no fork switch holds readers, so it is
	// never a switch's ancestor.
	SettledTip(ctx context.Context) (ochainsync.Tip, error)
	// ForkSwitchPrimaryChainTip is PrimaryChainTip, read once no fork switch
	// is between rewinding the chain to the fork's ancestor and adding the
	// fork's blocks.
	ForkSwitchPrimaryChainTip(ctx context.Context) (ochainsync.Tip, error)
	// UtxoByRefIncludingSpent returns an output whether or not it has been
	// spent, so transaction predicates can resolve the inputs of
	// transactions replayed from history.
	UtxoByRefIncludingSpent(
		ctx context.Context,
		txId []byte,
		outputIdx uint32,
	) (*models.Utxo, error)
}

// UtxorpcMempool is the subset of mempool.Mempool needed by the UTxO RPC
// server.
type UtxorpcMempool interface {
	AddTransaction(ctx context.Context, txType uint, txBytes []byte) error
	// TransactionsBounded returns a prefix of the pool in its snapshot
	// order holding at most maxItems transactions whose CBOR totals at most
	// maxBytes, together with the pool's total transaction count. A bound of
	// zero or less is not applied. The first transaction is returned even
	// when it alone exceeds maxBytes, so a non-empty pool never yields an
	// empty result.
	TransactionsBounded(
		maxItems int,
		maxBytes int64,
	) ([]mempool.MempoolTransaction, int)
	// PendingOutput returns an output of a pool transaction, or of a
	// confirmed one the ledger has not applied yet, including one that
	// another pool transaction spends.
	PendingOutput(
		txId lcommon.Blake2b256,
		index uint32,
	) (lcommon.TransactionOutput, bool)
}

// UtxorpcEventBus is the subset of event.EventBus needed by the UTxO RPC
// server.
type UtxorpcEventBus interface {
	SubscribeFunc(
		eventType event.EventType,
		handlerFunc event.EventHandlerFunc,
	) event.EventSubscriberId
	Unsubscribe(eventType event.EventType, subId event.EventSubscriberId)
	UnsubscribeAndWait(eventType event.EventType, subId event.EventSubscriberId)
}
