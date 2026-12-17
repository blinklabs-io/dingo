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

package mesh

import (
	"context"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/mempool"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

// MeshChain is the subset of chain.Chain needed by the Mesh server.
type MeshChain interface {
	Tip() ochainsync.Tip
}

// MeshDatabase is the subset of database.Database needed by the Mesh server:
// blocks, transactions and the address UTxO reads, all served from the
// IndexerDB. A read that pairs a block with other rows goes through
// ReadSnapshot; the other methods each read in a transaction of their own.
type MeshDatabase interface {
	GetTransactionByHash(ctx context.Context, hash []byte) (*models.Transaction, error)
	// ScanUtxosByAddress visits every UTxO matching q's exact address
	// patterns in bounded pages from one snapshot and returns the tip stored
	// in that snapshot.
	ScanUtxosByAddress(
		ctx context.Context,
		q *models.UtxoWithOrderingQuery,
		maxCandidates int,
		maxBytes int64,
		visit func([]models.UtxoWithOrdering) error,
	) (ochainsync.Tip, error)
	// UtxoBalanceByAddress aggregates the live balance held at exactly addr
	// without materializing its UTxOs or reading their CBOR, and returns the
	// tip stored in the snapshot it read. It returns
	// models.ErrExactAddressIndexIncomplete when the exact-address index
	// that aggregate relies on is unavailable; ScanUtxosByAddress still
	// answers then.
	UtxoBalanceByAddress(
		ctx context.Context,
		addr lcommon.Address,
	) (models.AddressBalance, ochainsync.Tip, error)
	// ReadSnapshot runs fn against one consistent view of the IndexerDB.
	// Every read made through the view sees the same chain state, so a
	// rollback that commits while fn runs cannot pair a block with rows
	// from a different chain. fn receives ctx.
	ReadSnapshot(
		ctx context.Context,
		fn func(context.Context, MeshSnapshot) error,
	) error
}

// MeshSnapshot is a MeshDatabase read view that is fixed when it is opened.
// It is valid only inside the ReadSnapshot callback that received it.
type MeshSnapshot interface {
	// Tip is the IndexerDB tip the view was anchored at.
	Tip() ochainsync.Tip
	BlockByHash(ctx context.Context, hash []byte) (models.Block, error)
	// BlockByIndex looks up a block by its Cardano block height, which is
	// the numbering the Mesh API exposes as block_identifier.index.
	// Translating that height to the storage layer's own block index is
	// the implementation's responsibility.
	BlockByIndex(ctx context.Context, height uint64) (models.Block, error)
	GetTransactionsByBlockHash(
		ctx context.Context,
		hash []byte,
	) ([]models.Transaction, error)
	UtxoBalanceByAddressAtSlot(
		ctx context.Context,
		addr lcommon.Address,
		slot uint64,
	) (models.AddressBalance, error)
}

// MeshLedgerState is the subset of ledger.LedgerState needed by the Mesh server.
type MeshLedgerState interface {
	GetCurrentPParams() lcommon.ProtocolParameters
	GetCurrentPParamsForReporting() lcommon.ProtocolParameters
	SlotToTime(slot uint64) (time.Time, error)
}

// MeshSyncProgress is an optional ledger capability for network/status.
// Progress is between 0 (unknown) and 1 (applied ledger caught up with the
// known upstream target), matching ledger.LedgerState.SyncProgress.
// It does not establish peer freshness or node readiness.
type MeshSyncProgress interface {
	SyncProgress() float64
}

// MeshMempool is the subset of mempool.Mempool needed by the Mesh server.
type MeshMempool interface {
	AddTransaction(ctx context.Context, txType uint, txBytes []byte) error
	GetTransaction(hash string) (mempool.MempoolTransaction, bool)
	// TransactionHashes lists at most maxItems transaction hashes without
	// copying transaction bodies, plus the total pool size.
	TransactionHashes(maxItems int) ([]string, int)
}
