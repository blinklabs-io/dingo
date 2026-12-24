package node

import (
	"context"

	"github.com/blinklabs-io/dingo/database"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// processBlockTxsBatched applies txs without prepared rows.
func (b *Backfill) processBlockTxsBatched(
	ctx context.Context,
	txs []lcommon.Transaction,
	point ocommon.Point,
	epochId uint64,
	eraId uint,
	pp lcommon.ProtocolParameters,
	offsets *database.BlockIngestionResult,
	acc database.BatchAccumulator,
	txn *database.Txn,
	skipInputRecovery bool,
) error {
	return b.processPreparedBlockTxs(
		ctx, txs, nil, point, epochId, eraId, pp, offsets, acc, txn,
		skipInputRecovery,
	)
}
