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

package ouroboros

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/leiosheader"
	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// blockfetchMetricsCdfUpdateInterval controls how often CDF metrics are
// recomputed. Updating on every block is wasteful; every 32 blocks (or
// on late blocks) is sufficient for dashboard accuracy.
const blockfetchMetricsCdfUpdateInterval = 32

// blockfetchMaxBlocksFloor is the minimum cap on blocks served for a single
// BlockFetch range request, applied regardless of the network's security
// parameter K. This prevents a peer from using a single request to make the
// server stream the entire chain, while never capping below
// ledger.BlockfetchBatchSize (500), the largest range this implementation's
// own chainsync client ever requests in one call: without this floor, a
// custom or test network configured with a small K would reject Dingo's own
// chainsync batches.
const blockfetchMaxBlocksFloor = 10 * ledger.BlockfetchBatchSize

// blockfetchMaxInFlightBytes is the per-connection bound on the total
// expected size of outstanding pipelined block-fetch ranges.
const blockfetchMaxInFlightBytes = 3 * ledger.BlockfetchMaxRangeBytes

// blockfetchMaxConcurrentPointLookups bounds point validation across all
// peers. A saturated server answers NoBlocks before opening another database
// transaction.
const blockfetchMaxConcurrentPointLookups = 32

// maxBlockFetchBlocksForSecurityParam returns the maximum number of blocks
// served for a single BlockFetch range request. The bound is on the actual
// resource cost (blocks iterated and sent) rather than on slot distance: on
// a sparse or low-active-slot-coefficient custom network, a run of
// consecutive real blocks can span far more slots than mainnet's 3k/f
// stability window, so rejecting purely on slot distance discards valid
// requests.
//
// It is not sized to Dingo's own chainsync client; it governs every peer,
// and an honest peer's candidate fragment -- and so a legitimate BlockFetch
// range -- scales with the network's own security parameter K, not with any
// one implementation's batch size. 3*K reuses the same numerator the
// removed slot-distance check (3k/f) used, reinterpreted as a block count
// once the active-slot-coefficient factor no longer applies; it is a chosen
// safety margin, not a protocol guarantee. blockfetchMaxBlocksFloor keeps a
// small-K network from capping below Dingo's own batch size.
func maxBlockFetchBlocksForSecurityParam(k int) int {
	if k < 0 {
		k = 0
	}
	if dynamic := 3 * k; dynamic > blockfetchMaxBlocksFloor {
		return dynamic
	}
	return blockfetchMaxBlocksFloor
}

// errBlockfetchRangeExceededMaxBlocks is returned by blockfetchServerSendBatch
// when a range would serve more blocks than maxBlockFetchBlocksForSecurityParam
// allows. blockfetchServerRequestRange's async goroutine reports every
// non-nil error through reportBlockfetchServerAsyncError, which logs at
// Error and closes the connection again; this sentinel lets that reporter
// recognize the case already fully handled (WARN logged, connection closed)
// at the point the cap was hit, and skip the redundant Error log and second
// Close() call.
//
// In practice this should be rare: blockfetchServerRequestRange rejects an
// oversized range with NoBlocks before StartBatch for any range whose block
// count is knowable up front, so an honest peer gets a recoverable signal
// instead of reaching this backstop. It stays as defense in depth for cases
// the up-front check cannot cover, such as a concurrent rollback changing
// the chain after validation or a Byron-EBB block-number tie undercounting
// the range.
var errBlockfetchRangeExceededMaxBlocks = errors.New(
	"blockfetch range exceeded maximum block count",
)

// errBlockfetchBatchShortOfEnd is returned by blockfetchServerSendBatch when
// the chain changed under an in-flight batch and the iterator stopped before
// the requested end point. BlockFetch has no message for a partial batch and
// every client treats BatchDone short of the range end as a protocol
// violation, so the server drops the connection instead. The sentinel marks
// the condition as already logged and handled, like
// errBlockfetchRangeExceededMaxBlocks.
var errBlockfetchBatchShortOfEnd = errors.New(
	"blockfetch batch ended before the requested range end",
)

// blockfetchMaxConsecutiveNoBlocks is the number of failed range lookups one
// connection may make without a successful range between them. The allowance
// covers the few different unavailable points a healthy tip race can produce,
// while rotating the requested point cannot reset the budget.
const blockfetchMaxConsecutiveNoBlocks = 5

// blockfetchServerSendDrainTimeout is the maximum time the range server waits
// for the underlying protocol send queue to drain between blockfetch messages.
const blockfetchServerSendDrainTimeout = 60 * time.Second

type blockfetchNoBlocksState struct {
	Count int
}

type blockfetchRangeIterator interface {
	Next(bool) (*chain.ChainIteratorResult, error)
	Cancel()
}

type blockfetchBatchServer interface {
	StartBatch() error
	Block(uint, []byte) error
	BatchDone() error
}

type blockfetchSendDrainWaiter interface {
	WaitSendQueueDrained(time.Duration) bool
}

// blockfetchPacedServer gives the gOuroboros block-fetch server the send-queue
// wait that blockfetchServerWaitForSendDrain looks for. Server does not
// promote the wait of its protocol instance, so without this wrapper that
// function's type assertion fails and the sender runs ahead of the peer.
type blockfetchPacedServer struct {
	*blockfetch.Server
}

var _ blockfetchSendDrainWaiter = blockfetchPacedServer{}

// WaitSendQueueDrained waits on the server's current protocol instance.
func (s blockfetchPacedServer) WaitSendQueueDrained(
	timeout time.Duration,
) bool {
	return s.ProtocolInstance().WaitSendQueueDrained(timeout)
}

// managedConnection is what a protocol handler may do with a connection the
// connection manager owns: wait for its teardown and drop the transport. It
// deliberately has no ErrorChan: the manager is the only receiver of that
// one-shot channel, so a handler that received from it could take the error
// the manager's cleanup is waiting for.
type managedConnection interface {
	Done() <-chan struct{}
	Close() error
}

// connWithDone adapts a manager-owned *ouroboros.Connection and the teardown
// signal from GetConnectionWithDone to managedConnection.
type connWithDone struct {
	conn     *ouroboros.Connection
	done     <-chan struct{}
	closeErr func() error
}

func (c connWithDone) Done() <-chan struct{} { return c.done }

// Close waits, for a bounded time, until no callback of the connection is
// still running. It is only used from goroutines the callbacks start, never
// from a callback of the connection itself.
func (c connWithDone) Close() error {
	return connmanager.CloseOuroborosConn(context.Background(), c.conn)
}

func (c connWithDone) CloseError() error {
	if c.closeErr == nil {
		return nil
	}
	return c.closeErr()
}

// blockFetchKey identifies one outstanding RequestRange call. gouroboros'
// nextRequestId is scoped per connection, so requestId alone is not globally
// unique; connId alone is exactly the clobber this key exists to avoid, since
// pipelining lets more than one request be outstanding on the same
// connection at once.
type blockFetchKey struct {
	connId    ouroboros.ConnectionId
	requestId uint64
}

// blockfetchRangeRequester is the subset of *blockfetch.Client
// BlockfetchClientRequestRange calls. Extracted so its dispatch and
// blockFetchStarts bookkeeping can be tested without a live connection
// registered in connManager.
type blockfetchRangeRequester interface {
	RequestRange(
		ctx context.Context,
		req blockfetch.RangeRequest,
	) (uint64, error)
}

func (o *Ouroboros) blockfetchServerConnOpts() []blockfetch.BlockFetchOptionFunc {
	return []blockfetch.BlockFetchOptionFunc{
		blockfetch.WithRequestRangeFunc(
			o.instrumentBlockfetchRequestRange(o.blockfetchServerRequestRange),
		),
	}
}

func (o *Ouroboros) blockfetchClientConnOpts() []blockfetch.BlockFetchOptionFunc {
	opts := []blockfetch.BlockFetchOptionFunc{
		// Take the raw block callback so dingo decodes the block itself. This
		// lets the Musashi-scoped Conway-with-Leios-header decode run; the
		// decoded callback would let gouroboros' strict Conway decode fail
		// before dingo can intervene (mirrors the chain-sync header path).
		blockfetch.WithBlockRawFunc(
			o.instrumentBlockfetchBlockRaw(o.blockfetchClientBlockRaw),
		),
		// gouroboros decodes every block before the raw callback runs, so
		// the size bound has to run here to keep an oversized block from
		// reaching any decoder.
		blockfetch.WithBlockPreDecodeFunc(
			func(_ blockfetch.CallbackContext, blockType uint, raw []byte) error {
				if err := o.fetchedBlockWithinLimit(blockType, raw); err != nil {
					return err
				}
				return rejectOversizedBlockRationals(blockType, raw)
			},
		),
		// RangeDoneFunc replaces BatchDoneFunc: with RequestPipelining
		// enabled, every request's terminal outcome (success, NoBlocks, or
		// any transport/protocol failure) is reported here instead, exactly
		// once per request, whether or not it ever started streaming.
		// BatchDoneFunc is never invoked for a pipelined request.
		blockfetch.WithRangeDoneFunc(
			o.instrumentBlockfetchRangeDone(o.blockfetchClientRangeDone),
		),
		blockfetch.WithRequestPipelining(true),
		// Ranges carry real size estimates, so the default budget (100 x
		// 88 KiB) would admit one heavy range at a time and end pipelining.
		// Sized for the active range, its prefetched successor, and one more
		// range of slack for estimate error.
		blockfetch.WithMaxInFlightBytes(blockfetchMaxInFlightBytes),
		blockfetch.WithBatchStartTimeout(60 * time.Second),
		blockfetch.WithBlockTimeout(60 * time.Second),
	}
	if o.config.RequestWriteRecorder != nil {
		opts = append(
			opts,
			blockfetch.WithWriteRecorder(o.config.RequestWriteRecorder),
		)
	}
	if o.config.BodyReceiveRecorder != nil {
		opts = append(
			opts,
			blockfetch.WithReceiveRecorder(o.config.BodyReceiveRecorder),
		)
	}
	return opts
}

// declaredBodySizeFor returns the body size declared by the header of a block
// this node is fetching.
func (o *Ouroboros) declaredBodySizeFor(hash []byte) (uint64, bool) {
	if o.declaredBodySize != nil {
		return o.declaredBodySize(hash)
	}
	if isNilInterface(o.ledgerState) {
		return 0, false
	}
	return o.ledgerState.DeclaredBodySize(hash)
}

// byronBlockSizeLimitFor returns the largest valid serialized Byron block of
// the given kind.
func (o *Ouroboros) byronBlockSizeLimitFor(boundary bool) (uint64, bool) {
	if o.byronBlockSizeLimit != nil {
		return o.byronBlockSizeLimit(boundary)
	}
	if isNilInterface(o.ledgerState) {
		return 0, false
	}
	return o.ledgerState.ByronBlockSizeLimit(boundary)
}

// fetchedBlockWithinLimit refuses a fetched block larger than any valid block
// it could be, before any decoder runs. A Byron block is bounded by the Byron
// block size limit for its kind. Any later block is bounded by the body size
// its header declares, when the node holds that header.
func (o *Ouroboros) fetchedBlockWithinLimit(blockType uint, raw []byte) error {
	switch blockType {
	case gledger.BlockTypeByronEbb, gledger.BlockTypeByronMain:
		limit, ok := o.byronBlockSizeLimitFor(
			blockType == gledger.BlockTypeByronEbb,
		)
		if ok && uint64(len(raw)) > limit {
			return fmt.Errorf(
				"byron block of %d bytes exceeds the %d byte limit",
				len(raw),
				limit,
			)
		}
		return nil
	}
	return blockWithinDeclaredSize(raw, o.declaredBodySizeFor)
}

// blockWithinDeclaredSize refuses a block longer than its header allows. Block
// validation requires the body to be exactly the size the header declares,
// and the body is everything after the header, so a valid block ends at its
// header plus the declared body, or one break byte later when its array is
// indefinite-length. The header hash commits to the declared size, so the
// bound needs no protocol parameters, which a later epoch may change. A block
// whose header declaredBodySize does not know is left to the decoder.
func blockWithinDeclaredSize(
	raw []byte,
	declaredBodySize func(hash []byte) (uint64, bool),
) error {
	header, headerEnd, ok := safedecode.ArrayFirstItem(raw)
	if !ok {
		return nil
	}
	bodySize, ok := declaredBodySize(lcommon.Blake2b256Hash(header).Bytes())
	if !ok {
		return nil
	}
	// #nosec G115 -- headerEnd is an offset within raw.
	limit := uint64(headerEnd) + bodySize
	if raw[0]&0x1f == 31 {
		// An indefinite-length array ends with a break byte.
		limit++
	}
	if uint64(len(raw)) > limit {
		return fmt.Errorf(
			"block of %d bytes exceeds the %d byte limit its header allows",
			len(raw),
			limit,
		)
	}
	return nil
}

// rejectOversizedBlockRationals refuses a rational the ledger would refuse,
// whose decode cost is quadratic in its size, before any decoder runs. Peer
// bytes are decoded before the body is compared with the header's body hash
// and before the block is matched to a requested range, so this must run from
// the pre-decode callback as well as ahead of dingo's own decode. The width
// follows the block's wire format, never the local ledger's protocol version:
// see rationalWidthForTxType.
func rejectOversizedBlockRationals(blockType uint, raw []byte) error {
	if blockType != gledger.BlockTypeDijkstra {
		return nil
	}
	return safedecode.RejectOversizedRationals(
		raw,
		rationalWidthForTxType(gledger.TxTypeDijkstra),
	)
}

// decodeBlockfetchBlock decodes a fetched block, choosing the decoder by block
// type. On the Musashi prototype network, blocks tagged Conway (block type 7)
// carry the Leios header extension (leios_certified/leios_announcement) in a
// 12-field header body that gouroboros' strict Conway decoder rejects.
// models.DecodeConwayBlock reconstructs those while preserving the original
// wire bytes so the block hash matches the chain-sync header hash. The strict
// Conway decoder that every real Conway network relies on is left untouched.
// All other networks and block types decode exactly as gouroboros would.
func (o *Ouroboros) decodeBlockfetchBlock(
	blockType uint,
	raw []byte,
) (block gledger.Block, err error) {
	if err := o.fetchedBlockWithinLimit(blockType, raw); err != nil {
		return nil, err
	}
	if err := rejectOversizedBlockRationals(blockType, raw); err != nil {
		return nil, err
	}
	defer func() {
		if err == nil && block != nil {
			block.Hash()
		}
	}()
	if o.config.NetworkMagic == ouroboros.NetworkCardanoMusashi.NetworkMagic &&
		blockType == gledger.BlockTypeConway {
		return models.DecodeConwayPeerBlock(
			raw,
			o.dijkstraHeaderHashEncoding(),
		)
	}
	if blockType == gledger.BlockTypeDijkstra {
		block, err = models.DecodeDijkstraPeerBlock(raw)
		if err != nil {
			return nil, err
		}
		if o.requiresLeiosDijkstraHeader() {
			if err := requireLeiosHeaderExtension(block.Header()); err != nil {
				return nil, err
			}
		}
		return block, nil
	}
	return gledger.NewBlockFromCbor(blockType, raw)
}

// blockfetchClientBlockRaw decodes the raw fetched block (via
// decodeBlockfetchBlock, through the shared decode cache) and forwards the
// decoded block to the shared block handler.
//
// Multiple connections routinely deliver byte-identical block bytes around
// the same time (several peers relaying the same freshly-produced block), so
// the decode is keyed by content hash and shared across connections: the
// first connection to submit a given block's bytes decodes it, and every
// other connection submitting the identical bytes -- concurrently or
// afterward -- reuses that result instead of redoing the parse.
func (o *Ouroboros) blockfetchClientBlockRaw(
	ctx blockfetch.CallbackContext,
	blockType uint,
	blockData []byte,
) (err error) {
	// The block's trace is only known once it has decoded, so the span is
	// started afterwards and backdated to cover the decode.
	received := time.Now()
	var decodeSpan trace.Span
	var observationAttrs []attribute.KeyValue
	decodeOutcome := o.recordBlockDecodeCacheOutcome
	if tracing.Complete() {
		var writeSession uint64
		if ctx.Client != nil {
			writeSession = ctx.Client.WriteObservationSession()
		}
		if writeSession == 0 || ctx.RequestId == 0 ||
			ctx.ReceiveObservationID == 0 ||
			ctx.ReceivedAt.IsZero() {
			tracing.MarkIncomplete()
		}
		observationAttrs = []attribute.KeyValue{
			attribute.String("peer.connection_id", ctx.ConnectionId.String()),
			tracing.Unsigned("peer.session", writeSession),
			tracing.Unsigned(
				"protocol.session",
				tracing.ProtocolSession(ctx.Context()),
			),
			tracing.Unsigned("request.id", ctx.RequestId),
			tracing.Unsigned("receive.id", ctx.ReceiveObservationID),
			attribute.Int("block.size", len(blockData)),
			tracing.Unsigned("block.type", uint64(blockType)),
		}
		_, decodeSpan = tracing.StartAt(
			o.tracingContext(),
			"block.body.decode",
			received,
			observationAttrs...)
		if !ctx.ReceivedAt.IsZero() {
			decodeSpan.AddEvent(
				"body.raw_received",
				trace.WithTimestamp(ctx.ReceivedAt),
			)
		}
		decodeSpan.AddEvent("consumer.entered", trace.WithTimestamp(received))
		span := decodeSpan
		decodeOutcome = func(decoded bool) {
			span.SetAttributes(attribute.Bool("decode.executed", decoded))
			o.recordBlockDecodeCacheOutcome(decoded)
		}
	}
	key := hashDecodeInput(blockType, blockData)
	cacheBytes := decodeCacheChargeForRaw(len(blockData))
	if !hasCborArrayEnvelope(blockData) {
		cacheBytes = int(^uint(0) >> 1)
	}
	block, err := decodeWithPanicSafeMetricsSized(
		o.blockDecodeCache,
		key,
		cacheBytes,
		true,
		func() (gledger.Block, error) {
			decodeStart := time.Now()
			block, err := o.decodeBlockfetchBlock(blockType, blockData)
			if o.blockfetchMetrics != nil {
				o.blockfetchMetrics.stageDecode.Observe(
					time.Since(decodeStart).Seconds(),
				)
			}
			// Wrapped with the block type below.
			return block, err
		},
		decodeOutcome,
	)
	if decodeSpan != nil {
		decodedAt := time.Now()
		if err == nil && block != nil {
			decodeSpan.SetAttributes(
				attribute.String(
					"block.hash",
					hex.EncodeToString(block.Hash().Bytes()),
				),
			)
		}
		decodeErr := err
		if block == nil && decodeErr == nil {
			decodeErr = errors.New("decoded nil block with no error")
		}
		tracing.EndAt(
			decodeSpan,
			decodeErr,
			received.Add(decodedAt.Sub(received)),
		)
		if decodeErr == nil && block != nil {
			tracing.ObserveHeader(
				o.tracingContext(),
				"block.body.decoded",
				block,
				decodedAt,
				observationAttrs...)
		}
	}
	if err != nil {
		return fmt.Errorf(
			"decode block-fetch block (block type %d): %w",
			blockType,
			err,
		)
	}
	if block == nil {
		o.blockDecodeCache.remove(key)
		// decodeCache's contract is (nil value, non-nil err) on failure, but
		// that is a convention on decodeFn, not something the generic cache
		// itself enforces -- guard explicitly rather than trust it silently.
		return fmt.Errorf(
			"decode block-fetch block (block type %d): decoded nil block with no error",
			blockType,
		)
	}
	_, span := tracing.StartHeader(
		o.tracingContext(),
		tracing.StageBodyReceived,
		"block.body_received",
		block,
		trace.WithTimestamp(received),
	)
	if span.IsRecording() {
		span.SetAttributes(
			attribute.String(
				"peer.connection_id",
				ctx.ConnectionId.String(),
			),
			tracing.Uint64("block.slot", block.SlotNumber()),
			attribute.Int("block.size", len(blockData)),
		)
	}
	defer func() { tracing.End(span, err) }()
	return o.blockfetchClientBlock(ctx, blockType, block)
}

// InvalidateBlockDecodeCache removes a decoded block when the ledger rejects it
// after asynchronous blockfetch event delivery.
func (o *Ouroboros) InvalidateBlockDecodeCache(blockType uint, raw []byte) {
	o.blockDecodeCache.remove(hashDecodeInput(blockType, raw))
}

func (o *Ouroboros) blockfetchServerRequestRange(
	ctx blockfetch.CallbackContext,
	start ocommon.Point,
	end ocommon.Point,
) (retErr error) {
	observation := observeServedRange(o.tracingContext(), ctx, start, end)
	if observation != nil {
		defer func() {
			if !observation.handedOff {
				observation.finish(retErr)
			}
		}()
	}
	o.recordServedActivity(ctx.ConnectionId)
	// Validate that start is not after end
	if start.Slot > end.Slot {
		o.config.Logger.Warn(
			"blockfetch: requested range has start after end, sending NoBlocks",
			"connection_id", ctx.ConnectionId.String(),
			"start_slot", start.Slot,
			"end_slot", end.Slot,
		)
		if err := ctx.Server.NoBlocks(); err != nil {
			return fmt.Errorf(
				"blockfetch NoBlocks after invalid range: %w",
				err,
			)
		}
		o.blockfetchRecordNoBlocksAndMaybeClose(
			ctx.ConnectionId,
			start,
			"blockfetch: closing stuck peer after repeated inverted range requests",
			"blockfetch: peer stuck on inverted range",
		)
		return nil
	}
	// Reserve range capacity before the first allocation (the chain
	// iterator below and the sender goroutine). Saturation is answered with
	// NoBlocks, the only rejection BlockFetch defines for a request.
	release, admitted := o.blockfetchRangeAdmission.reserve(
		ctx.ConnectionId,
		ctx.Server.ProtocolInstance().DoneChan(),
	)
	if admitted != blockfetchRangeAdmitted {
		return o.blockfetchRejectSaturated(ctx, start, admitted)
	}
	handedOff := false
	defer func() {
		if !handedOff {
			release()
		}
	}()
	select {
	case o.blockfetchLookupSlots <- struct{}{}:
		defer func() { <-o.blockfetchLookupSlots }()
	default:
		o.config.Logger.Debug(
			"blockfetch: point lookup admission saturated, sending NoBlocks",
			"connection_id", ctx.ConnectionId.String(),
			"start_slot", start.Slot,
		)
		if err := ctx.Server.NoBlocks(); err != nil {
			return fmt.Errorf(
				"blockfetch NoBlocks after lookup saturation: %w",
				err,
			)
		}
		return nil
	}
	// The requested slot span is not validated here: on a sparse or
	// low-active-slot-coefficient network, a valid run of consecutive
	// blocks can span far more slots than mainnet's stability window.
	// Resource usage is instead bounded by actual block count,
	// below, scaled to the network's own security parameter.
	//
	// Validate that the start point exists in our chain
	chainIter, err := o.ledgerState.GetChainFromPoint(start, true)
	if err != nil {
		o.config.Logger.Debug(
			"blockfetch: start point not found in chain, sending NoBlocks",
			"connection_id", ctx.ConnectionId.String(),
			"start_slot", start.Slot,
			"error", err,
		)
		if err := ctx.Server.NoBlocks(); err != nil {
			return fmt.Errorf(
				"blockfetch NoBlocks after start point not found: %w",
				err,
			)
		}
		o.blockfetchRecordNoBlocksAndMaybeClose(
			ctx.ConnectionId,
			start,
			"blockfetch: closing stuck peer after repeated missing-point requests",
			"blockfetch: peer stuck on missing point",
		)
		return nil
	}
	// Validate the requested end point against the same canonical chain. The
	// iterator must not be allowed to turn a missing or forked end point into a
	// successful short batch.
	endIter, err := o.ledgerState.GetChainFromPoint(end, true)
	if err != nil {
		o.config.Logger.Debug(
			"blockfetch: end point not found in chain, sending NoBlocks",
			"connection_id", ctx.ConnectionId.String(),
			"end_slot", end.Slot,
			"error", err,
		)
		chainIter.Cancel()
		if err := ctx.Server.NoBlocks(); err != nil {
			return fmt.Errorf(
				"blockfetch NoBlocks after end point not found: %w",
				err,
			)
		}
		o.blockfetchRecordNoBlocksAndMaybeClose(
			ctx.ConnectionId,
			start,
			"blockfetch: closing stuck peer after repeated missing end-point requests",
			"blockfetch: peer stuck on missing end point",
		)
		return nil
	}
	if start.Slot == end.Slot && !bytes.Equal(start.Hash, end.Hash) {
		orderIter, orderErr := o.ledgerState.GetChainFromPoint(start, true)
		ordered := false
		if orderErr == nil && orderIter != nil {
			ordered = blockfetchStartPrecedesEnd(orderIter, start, end)
			orderIter.Cancel()
		}
		if !ordered {
			o.config.Logger.Warn(
				"blockfetch: requested range has start after end in one slot, sending NoBlocks",
				"connection_id", ctx.ConnectionId.String(),
				"slot", start.Slot,
			)
			endIter.Cancel()
			chainIter.Cancel()
			if err := ctx.Server.NoBlocks(); err != nil {
				return fmt.Errorf(
					"blockfetch NoBlocks after same-slot inverted range: %w",
					err,
				)
			}
			o.blockfetchRecordNoBlocksAndMaybeClose(
				ctx.ConnectionId,
				start,
				"blockfetch: closing stuck peer after repeated inverted range requests",
				"blockfetch: peer stuck on inverted range",
			)
			return nil
		}
	}
	appliedTip := o.ledgerTip()
	tipIter, tipErr := o.ledgerState.GetChainFromPoint(appliedTip.Point, true)
	if tipErr == nil {
		tipIter.Cancel()
	}
	endApplied := tipErr == nil && blockfetchEndAtOrBeforeAppliedTip(
		endIter,
		end,
		appliedTip.Point,
	)
	endIter.Cancel()
	// A peer sent the tentative header fetches its block before the ledger
	// applies it.
	if !endApplied && !o.isTentativeHeader(end) {
		o.config.Logger.Debug(
			"blockfetch: end point is ahead of the applied ledger tip, sending NoBlocks",
			"connection_id", ctx.ConnectionId.String(),
			"end_slot", end.Slot,
			"applied_tip_slot", appliedTip.Point.Slot,
			"error", tipErr,
		)
		chainIter.Cancel()
		if err := ctx.Server.NoBlocks(); err != nil {
			return fmt.Errorf(
				"blockfetch NoBlocks after unapplied end point: %w",
				err,
			)
		}
		o.blockfetchRecordNoBlocksAndMaybeClose(
			ctx.ConnectionId,
			start,
			"blockfetch: closing stuck peer after repeated unapplied range requests",
			"blockfetch: peer stuck on unapplied range",
		)
		return nil
	}
	maxBlocks := maxBlockFetchBlocksForSecurityParam(
		o.ledgerSecurityParam(),
	)
	// maxBlockFetchBlocksForSecurityParam never returns negative.
	maxBlocksU64 := uint64(maxBlocks) // #nosec G115
	// Validate that the range does not exceed the block-count bound.
	// This mirrors the other invalid-range rejections above instead of
	// silently dropping the connection mid-batch: an honest peer whose range
	// is genuinely larger than the network supports gets a clean, accounted
	// NoBlocks it can act on, rather than a transport reset it would only
	// repeat by retrying the identical range. Best-effort: if either
	// endpoint's block cannot be resolved here -- for example, a race with a
	// concurrent rollback after the checks above -- skip this early check
	// and let blockfetchServerSendBatch's own resource bound enforce it
	// during streaming instead.
	if startBlock, startErr := o.ledgerState.GetBlock(start); startErr == nil {
		if endBlock, endErr := o.ledgerState.GetBlock(end); endErr == nil &&
			endBlock.Number >= startBlock.Number {
			blockCount := endBlock.Number - startBlock.Number + 1
			if blockCount > maxBlocksU64 {
				o.config.Logger.Debug(
					"blockfetch: range exceeds maximum block count, sending NoBlocks",
					"connection_id",
					ctx.ConnectionId.String(),
					"start_slot",
					start.Slot,
					"end_slot",
					end.Slot,
					"block_count",
					blockCount,
					"max_blocks",
					maxBlocks,
				)
				chainIter.Cancel()
				if err := ctx.Server.NoBlocks(); err != nil {
					return fmt.Errorf(
						"blockfetch NoBlocks after oversized range: %w",
						err,
					)
				}
				o.blockfetchRecordNoBlocksAndMaybeClose(
					ctx.ConnectionId,
					start,
					"blockfetch: closing stuck peer after repeated oversized range requests",
					"blockfetch: peer stuck on oversized range",
				)
				return nil
			}
		}
	}
	o.blockfetchResetNoBlocks(ctx.ConnectionId)
	// Start async process to send requested block range. The goroutine owns
	// the reservation from here on.
	handedOff = true
	if observation != nil {
		observation.handedOff = true
	}
	go func() {
		defer release()
		rawConn, connDone := o.connManager.GetConnectionWithDone(
			ctx.ConnectionId,
		)
		if rawConn == nil {
			chainIter.Cancel()
			if observation != nil {
				observation.outcome = "connection_closed"
				observation.finish(nil)
			}
			return
		}
		conn := connWithDone{conn: rawConn, done: connDone}
		err := o.blockfetchServerSendBatch(
			ctx.ConnectionId.String(),
			start,
			end,
			chainIter,
			blockfetchPacedServer{Server: ctx.Server},
			conn,
			maxBlocks,
			observation,
		)
		if err != nil {
			o.reportBlockfetchServerAsyncError(
				conn,
				ctx.ConnectionId.String(),
				start,
				end,
				err,
			)
		}
	}()
	return nil
}

// blockfetchEndAtOrBeforeAppliedTip reports whether an end point on the
// primary chain is at or before the applied tip. Equal-slot points need an
// iterator-order check because a Byron main block can share its slot and block
// number with the epoch-boundary block immediately before it.
func blockfetchEndAtOrBeforeAppliedTip(
	endIter blockfetchRangeIterator,
	end ocommon.Point,
	appliedTip ocommon.Point,
) bool {
	if len(appliedTip.Hash) == 0 {
		return false
	}
	if end.Slot < appliedTip.Slot {
		return true
	}
	if end.Slot > appliedTip.Slot {
		return false
	}
	for {
		next, err := endIter.Next(false)
		if err != nil || next == nil || next.Rollback ||
			next.Point.Slot != appliedTip.Slot {
			return false
		}
		if bytes.Equal(next.Point.Hash, appliedTip.Hash) {
			return true
		}
	}
}

// blockfetchStartPrecedesEnd reports whether end follows start on the chain
// when both points share a slot, which only a Byron epoch-boundary block and
// the main block after it do. Slot order alone cannot tell them apart.
func blockfetchStartPrecedesEnd(
	startIter blockfetchRangeIterator,
	start ocommon.Point,
	end ocommon.Point,
) bool {
	for {
		next, err := startIter.Next(false)
		if err != nil || next == nil || next.Rollback ||
			next.Point.Slot != start.Slot {
			return false
		}
		if bytes.Equal(next.Point.Hash, end.Hash) {
			return true
		}
	}
}

// blockfetchRejectSaturated answers a range request that exceeded the
// per-connection or global admission bound. BlockFetch permits pipelined range
// requests, so saturation is backpressure and must not feed the stuck-peer
// valve or disconnect a protocol-compliant peer.
func (o *Ouroboros) blockfetchRejectSaturated(
	ctx blockfetch.CallbackContext,
	start ocommon.Point,
	result blockfetchRangeAdmitResult,
) error {
	o.config.Logger.Debug(
		"blockfetch: range admission saturated, sending NoBlocks",
		"connection_id", ctx.ConnectionId.String(),
		"start_slot", start.Slot,
		"per_connection", result == blockfetchRangeConnSaturated,
	)
	if err := ctx.Server.NoBlocks(); err != nil {
		return fmt.Errorf("blockfetch NoBlocks after saturation: %w", err)
	}
	return nil
}

func (o *Ouroboros) blockfetchServerSendBatch(
	connectionID string,
	start ocommon.Point,
	end ocommon.Point,
	chainIter blockfetchRangeIterator,
	server blockfetchBatchServer,
	conn managedConnection,
	maxBlocks int,
	observations ...*servedRangeObservation,
) (retErr error) {
	var observation *servedRangeObservation
	if len(observations) > 0 {
		observation = observations[0]
	}
	if observation != nil {
		defer func() { observation.finish(retErr) }()
	}
	defer chainIter.Cancel()
	if err := server.StartBatch(); err != nil {
		o.config.Logger.Error(
			"blockfetch: failed to start batch",
			"connection_id", connectionID,
			"error", err,
		)
		return fmt.Errorf("blockfetch StartBatch failed: %w", err)
	}
	if err := o.blockfetchServerWaitForSendDrain(
		connectionID,
		start,
		end,
		server,
		conn,
		"StartBatch",
	); err != nil {
		// The drain error already names the phase.
		return err
	}
	reachedEnd := false
	blocksServed := 0
Loop:
	for {
		select {
		case <-conn.Done():
			if observation != nil {
				observation.outcome = "connection_closed"
			}
			return nil
		default:
			next, iterErr := chainIter.Next(false)
			if iterErr != nil {
				if errors.Is(iterErr, chain.ErrIteratorChainTip) {
					break Loop
				}
				o.config.Logger.Error(
					"blockfetch: iterator error, aborting batch",
					"connection_id", connectionID,
					"start_slot", start.Slot,
					"end_slot", end.Slot,
					"error", iterErr,
				)
				o.closeBlockfetchConnection(
					conn,
					connectionID,
					"iterator error after StartBatch",
				)
				return fmt.Errorf("blockfetch iterator failed: %w", iterErr)
			}
			if next == nil {
				break Loop
			}
			if next.Rollback {
				// A rollback raced this in-flight batch: the iterator
				// surfaced a rollback sentinel with a zero-value Block.
				// Serving it would stream a [0, null] block that a fetching
				// peer decodes as a nil-header Byron EBB and crashes
				// dereferencing it in SlotNumber(). The batch cannot be
				// completed, so it is abandoned below.
				break Loop
			}
			if next.Block.Slot > end.Slot {
				// The end point was validated before streaming started, so an
				// overshoot means the chain changed under the iterator.
				break Loop
			}
			if next.Block.Slot == end.Slot &&
				bytes.Equal(next.Point.Hash, end.Hash) {
				reachedEnd = true
			}
			blocksServed++
			if blocksServed > maxBlocks {
				// blockfetchServerRequestRange already rejects an oversized
				// range with NoBlocks before StartBatch when both
				// endpoints' block numbers are resolvable, so reaching this
				// backstop means that check could not run or undercounted
				// (a concurrent rollback, or a Byron-EBB block-number tie).
				// StartBatch() has already committed the protocol to this
				// batch, so the only safe recovery left is to drop the
				// transport (mirrors the other post-StartBatch error paths
				// below).
				o.config.Logger.Warn(
					"blockfetch: range exceeded maximum block count, closing connection",
					"connection_id", connectionID,
					"start_slot", start.Slot,
					"end_slot", end.Slot,
					"max_blocks", maxBlocks,
				)
				o.closeBlockfetchConnection(
					conn,
					connectionID,
					"range exceeded maximum block count after StartBatch",
				)
				return errBlockfetchRangeExceededMaxBlocks
			}
			blockBytes := next.Block.Cbor
			var sendSpan trace.Span
			if observation != nil {
				sendSpan = observation.beginBody(next.Block)
			}
			err := server.Block(
				next.Block.Type,
				blockBytes,
			)
			endSend(sendSpan, err)
			if err != nil {
				// After StartBatch(), the only safe recovery for a
				// failed stream is to drop the transport.
				o.config.Logger.Error(
					"blockfetch: failed to send block to peer",
					"connection_id", connectionID,
					"block_slot", next.Block.Slot,
					"start_slot", start.Slot,
					"end_slot", end.Slot,
					"error", err,
				)
				o.closeBlockfetchConnection(
					conn,
					connectionID,
					"failed to stream block after StartBatch",
				)
				return fmt.Errorf("blockfetch Block failed: %w", err)
			}
			if o.blockfetchMetrics != nil {
				o.blockfetchMetrics.servedBlockCount.Inc()
			}
			if observation != nil {
				observation.sent++
				observation.reached = reachedEnd
			}
			if err := o.blockfetchServerWaitForSendDrain(
				connectionID,
				start,
				end,
				server,
				conn,
				"Block",
			); err != nil {
				// The drain error already names the phase.
				return err
			}
			// Make sure we don't hang waiting for the next block if we've already hit the end
			if reachedEnd {
				break Loop
			}
		}
	}
	if !reachedEnd {
		// StartBatch committed the protocol to delivering every block
		// through end. A short BatchDone is a protocol violation that makes
		// the peer fail the request and tear the connection down anyway, so
		// drop the transport here.
		o.config.Logger.Warn(
			"blockfetch: chain changed mid-batch, closing connection",
			"connection_id", connectionID,
			"start_slot", start.Slot,
			"end_slot", end.Slot,
			"blocks_served", blocksServed,
		)
		o.closeBlockfetchConnection(
			conn,
			connectionID,
			"chain changed before range end after StartBatch",
		)
		return errBlockfetchBatchShortOfEnd
	}
	// Signal batch completion
	if err := server.BatchDone(); err != nil {
		o.config.Logger.Error(
			"blockfetch: failed to signal batch completion",
			"connection_id", connectionID,
			"start_slot", start.Slot,
			"end_slot", end.Slot,
			"error", err,
		)
		o.closeBlockfetchConnection(
			conn,
			connectionID,
			"failed to send BatchDone after StartBatch",
		)
		return fmt.Errorf("blockfetch BatchDone failed: %w", err)
	}
	if observation != nil {
		observation.batchDone = true
	}
	return nil
}

func (o *Ouroboros) blockfetchServerWaitForSendDrain(
	connectionID string,
	start ocommon.Point,
	end ocommon.Point,
	server blockfetchBatchServer,
	conn managedConnection,
	phase string,
) error {
	drainWaiter, ok := server.(blockfetchSendDrainWaiter)
	if !ok {
		return nil
	}
	if drainWaiter.WaitSendQueueDrained(blockfetchServerSendDrainTimeout) {
		return nil
	}
	select {
	case <-conn.Done():
		return nil
	default:
	}
	o.config.Logger.Error(
		"blockfetch: send queue did not drain",
		"connection_id", connectionID,
		"start_slot", start.Slot,
		"end_slot", end.Slot,
		"phase", phase,
		"timeout", blockfetchServerSendDrainTimeout,
	)
	o.closeBlockfetchConnection(
		conn,
		connectionID,
		"blockfetch send queue did not drain",
	)
	return fmt.Errorf(
		"blockfetch send queue did not drain after %s within %s",
		phase,
		blockfetchServerSendDrainTimeout,
	)
}

func (o *Ouroboros) reportBlockfetchServerAsyncError(
	conn io.Closer,
	connectionID string,
	start ocommon.Point,
	end ocommon.Point,
	err error,
) {
	if errors.Is(err, errBlockfetchRangeExceededMaxBlocks) ||
		errors.Is(err, errBlockfetchBatchShortOfEnd) {
		// blockfetchServerSendBatch already logged a WARN and closed the
		// connection for this expected, peer-triggered condition; an Error
		// log and a second Close() attempt here would be pure noise.
		return
	}
	o.config.Logger.Error(
		"blockfetch: async range server failed",
		"connection_id", connectionID,
		"start_slot", start.Slot,
		"end_slot", end.Slot,
		"error", err,
	)
	if closeErr := conn.Close(); closeErr != nil {
		o.config.Logger.Debug(
			"blockfetch: failed to close connection after async server error",
			"connection_id", connectionID,
			"error", closeErr,
		)
	}
}

func (o *Ouroboros) closeBlockfetchConnection(
	conn io.Closer,
	connectionID string,
	reason string,
) {
	if err := conn.Close(); err != nil {
		o.config.Logger.Debug(
			"blockfetch: failed to close connection after aborted batch",
			"connection_id", connectionID,
			"reason", reason,
			"error", err,
		)
	}
}

func (o *Ouroboros) blockfetchRecordNoBlocksAndMaybeClose(
	connId ouroboros.ConnectionId,
	start ocommon.Point,
	logMessage string,
	closeReason string,
) {
	if !o.blockfetchRecordNoBlocks(connId, start) {
		return
	}
	o.config.Logger.Warn(
		logMessage,
		"connection_id", connId.String(),
		"start_slot", start.Slot,
	)
	if o.connManager == nil {
		return
	}
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil {
		return
	}
	// This runs inside the connection's blockfetch callback, so only begin
	// the shutdown: waiting for the callback here would wait for ourselves.
	o.closeBlockfetchConnection(
		connmanager.OuroborosCloser{Conn: conn, Begin: true},
		connId.String(),
		closeReason,
	)
}

// blockfetchRecordNoBlocks increments the failed-lookup counter for connId and
// returns true when blockfetchMaxConsecutiveNoBlocks is reached.
func (o *Ouroboros) blockfetchRecordNoBlocks(
	connId ouroboros.ConnectionId,
	_ ocommon.Point,
) bool {
	o.blockFetchMutex.Lock()
	defer o.blockFetchMutex.Unlock()
	state := o.blockfetchNoBlocksCounts[connId]
	state.Count++
	o.blockfetchNoBlocksCounts[connId] = state
	return state.Count >= blockfetchMaxConsecutiveNoBlocks
}

func (o *Ouroboros) blockfetchResetNoBlocks(connId ouroboros.ConnectionId) {
	o.blockFetchMutex.Lock()
	delete(o.blockfetchNoBlocksCounts, connId)
	o.blockFetchMutex.Unlock()
}

func (o *Ouroboros) blockfetchConnClient(
	connId ouroboros.ConnectionId,
) (blockfetchRangeRequester, error) {
	if o.connManager == nil {
		return nil, errors.New("ConnManager not initialized")
	}
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil {
		return nil, fmt.Errorf(
			"failed to lookup connection ID: %s",
			connId.String(),
		)
	}
	return conn.BlockFetch().Client, nil
}

// BlockfetchClientRequestRange is called by the ledger when it needs to
// request a range of block bodies. It returns the request ID gouroboros
// assigned the range, which the caller can use to distinguish this request's
// events from another one outstanding on the same connection.
//
// RequestRange (unlike the GetBlockRange this replaced) returns as soon as
// the request is sent, not once the range has been delivered: the terminal
// outcome always arrives later through blockfetchClientRangeDone via
// RangeDoneFunc, including for a request that fails synchronously here for a
// reason other than never having been sent. Peer-governance failure scoring
// on a synchronous error is therefore this function's own responsibility --
// blockfetchClientRangeDone only ever sees a request that was actually
// queued.
func (o *Ouroboros) BlockfetchClientRequestRange(
	connId ouroboros.ConnectionId,
	start ocommon.Point,
	end ocommon.Point,
) (uint64, error) {
	client, err := o.blockfetchConnClient(connId)
	if err != nil {
		return 0, err
	}
	return o.dispatchBlockfetchRange(client, connId, start, end)
}

func (o *Ouroboros) dispatchBlockfetchRange(
	client blockfetchRangeRequester,
	connId ouroboros.ConnectionId,
	start, end ocommon.Point,
) (uint64, error) {
	dispatchStart := time.Now()
	// Zero makes the client charge one default block when the ledger has
	// no estimate for the range.
	var expectedBytes uint64
	if !isNilInterface(o.ledgerState) {
		expectedBytes = o.ledgerState.BlockfetchRangeExpectedBytes(start, end)
	}
	// context.Background() is deliberate: sendRequestRange's internal waits
	// (admission against the in-flight byte budget, and the queue-append send
	// token) already select on the connection's own protocol shutdown channel
	// in addition to ctx.Done(), so a request unblocks on connection teardown
	// even though this caller's context is never canceled directly.
	requestId, err := client.RequestRange(
		context.Background(),
		blockfetch.RangeRequest{
			Start:         start,
			End:           end,
			ExpectedBytes: expectedBytes,
		},
	)
	if err != nil {
		if o.peerGov != nil {
			latencyMs := time.Since(dispatchStart).Milliseconds()
			o.peerGov.UpdatePeerBlockFetchObservation(
				connId,
				float64(latencyMs),
				false,
			)
		}
		// Callers name the range request in their own wrap or log.
		return 0, err
	}
	if o.blockfetchMetrics != nil {
		o.blockfetchMetrics.requestsIssued.Inc()
		o.blockfetchMetrics.lastRequestUnixNano.Store(time.Now().UnixNano())
	}
	// RequestRange returns once the request is on the wire, so a peer that
	// replies immediately can drive blockfetchClientRangeDone to completion
	// on the protocol's receive goroutine before this insert runs. Recording
	// the start time anyway would leave an entry whose only deleter has
	// already fired, so consume the marker it left instead, and count the
	// completion it deferred now that the request is counted as issued.
	key := blockFetchKey{connId: connId, requestId: requestId}
	o.blockFetchMutex.Lock()
	rangeErr, doneEarly := o.blockFetchDoneEarly[key]
	if doneEarly {
		delete(o.blockFetchDoneEarly, key)
	} else {
		o.blockFetchStarts[key] = dispatchStart
	}
	o.blockFetchMutex.Unlock()
	if doneEarly {
		o.countBlockfetchRequestCompleted(rangeErr)
	}
	return requestId, nil
}

// blockfetchClientBlock updates metrics and peer scoring for a decoded block
// and forwards it to the shared block handler.
func (o *Ouroboros) blockfetchClientBlock(
	ctx blockfetch.CallbackContext,
	blockType uint,
	block gledger.Block,
) error {
	key := blockFetchKey{connId: ctx.ConnectionId, requestId: ctx.RequestId}
	o.blockFetchMutex.Lock()
	startTime, exists := o.blockFetchStarts[key]
	o.blockFetchMutex.Unlock()
	if exists {
		fetchDuration := time.Since(startTime)

		// Only publish block delay metrics after reaching tip once.
		// During catch-up all blocks are naturally "late" relative to
		// wall-clock time, which permanently poisons the CDF.
		atTip := o.ledgerState != nil && o.ledgerState.IsAtTip()
		if atTip && o.blockfetchMetrics != nil {
			// Calculate block delay as wallclock time minus block slot time (cardano-node compatible)
			var delaySeconds float64
			if blockSlotTime, err := o.ledgerState.SlotToTime(block.SlotNumber()); err == nil {
				delaySeconds = time.Since(blockSlotTime).Seconds()
			} else {
				delaySeconds = fetchDuration.Seconds()
			}

			o.blockfetchMetrics.blockDelay.Set(delaySeconds)
			o.blockfetchMetrics.recordAtTipBlock(
				block.BlockNumber(),
				block.SlotNumber(),
				block.Hash(),
				leiosheader.RankingBlockKind(block.Header()),
				delaySeconds,
				fetchDuration.Seconds(),
			)
			o.blockfetchMetrics.recentForks.recordParticipant(
				block.BlockNumber(),
				block.SlotNumber(),
				block.Hash(),
			)
			total := o.blockfetchMetrics.totalBlocksFetched.Add(1)
			// Cumulative CDF buckets: each counter includes all
			// blocks at or below its threshold.
			if delaySeconds < 1.0 {
				o.blockfetchMetrics.blocksUnder1s.Add(1)
			}
			if delaySeconds < 3.0 {
				o.blockfetchMetrics.blocksUnder3s.Add(1)
			}
			if delaySeconds < 5.0 {
				o.blockfetchMetrics.blocksUnder5s.Add(1)
			} else {
				o.blockfetchMetrics.lateBlocks.Inc()
			}
			if total == 1 ||
				total%blockfetchMetricsCdfUpdateInterval == 0 ||
				delaySeconds >= 5.0 {
				under1 := o.blockfetchMetrics.blocksUnder1s.Load()
				under3 := o.blockfetchMetrics.blocksUnder3s.Load()
				under5 := o.blockfetchMetrics.blocksUnder5s.Load()
				o.blockfetchMetrics.blockDelayCdfOne.Set(
					float64(under1) / float64(total) * 100,
				)
				o.blockfetchMetrics.blockDelayCdfThree.Set(
					float64(under3) / float64(total) * 100,
				)
				o.blockfetchMetrics.blockDelayCdfFive.Set(
					float64(under5) / float64(total) * 100,
				)
			}
		}

		if o.peerGov != nil {
			latencyMs := fetchDuration.Milliseconds()
			o.peerGov.UpdatePeerBlockFetchObservation(
				ctx.ConnectionId,
				float64(latencyMs),
				true,
			)
		}
	}
	if o.eventBus != nil &&
		o.eventBus.HasSubscribers(ledger.BlockfetchEventType) {
		// This runs on the blockfetch receive goroutine, which must not wait
		// on the ledger; see enqueueBlockfetchEvent.
		o.enqueueBlockfetchEvent(
			ctx.ConnectionId,
			event.NewEvent(
				ledger.BlockfetchEventType,
				ledger.BlockfetchEvent{
					ConnectionId: ctx.ConnectionId,
					RequestId:    ctx.RequestId,
					RawBlock:     block.Cbor(),
					Point: ocommon.NewPoint(
						block.SlotNumber(),
						block.Hash().Bytes(),
					),
					Type:  blockType,
					Block: block,
				},
			),
			len(block.Cbor()),
		)
	}
	return nil
}

// blockfetchClientRangeDone is the RangeDoneFunc for a pipelined request. It
// replaces blockfetchClientBatchDone: with RequestPipelining enabled, every
// request's terminal outcome -- success, NoBlocks, or any other
// transport/protocol failure -- is reported here exactly once, whether or not
// the request ever reached MsgStartBatch. rangeErr is nil for a request that
// completed successfully.
func (o *Ouroboros) blockfetchClientRangeDone(
	ctx blockfetch.CallbackContext,
	rangeErr error,
) error {
	// Clean up start time. An absent entry means this callback beat the
	// dispatching BlockfetchClientRequestRange to the map, so leave a marker
	// for it to consume rather than letting it insert an entry that no
	// further callback will ever remove.
	//
	// The completion is counted only for a request already counted as
	// issued. A marked one is counted by the dispatching call once
	// RequestRange succeeds; if it fails instead (gouroboros can drain a
	// queued request during protocol shutdown while its send is still
	// failing), the request was never counted as issued and its completion
	// is dropped with the marker, so completed never exceeds issued.
	key := blockFetchKey{connId: ctx.ConnectionId, requestId: ctx.RequestId}
	o.blockFetchMutex.Lock()
	_, started := o.blockFetchStarts[key]
	if started {
		delete(o.blockFetchStarts, key)
	} else {
		o.blockFetchDoneEarly[key] = rangeErr
	}
	o.blockFetchMutex.Unlock()
	if started {
		o.countBlockfetchRequestCompleted(rangeErr)
	}
	if o.eventBus != nil &&
		o.eventBus.HasSubscribers(ledger.BlockfetchEventType) {
		// Same per-connection queue as the blocks, so this BatchDone reaches
		// the ledger after every block the connection delivered before it.
		o.enqueueBlockfetchEvent(
			ctx.ConnectionId,
			event.NewEvent(
				ledger.BlockfetchEventType,
				ledger.BlockfetchEvent{
					ConnectionId: ctx.ConnectionId,
					RequestId:    ctx.RequestId,
					BatchDone:    true,
					RangeErr:     rangeErr,
				},
			),
			0,
		)
	}
	return nil
}

// instrumentBlockfetchRequestRange wraps the RequestRange callback. Note
// that blockfetchServerRequestRange validates the request synchronously
// then launches block delivery in a goroutine. The metric outcome label
// reflects only the synchronous validation result; failures during async
// streaming (iterator errors, Block, BatchDone) close the connection via
// reportBlockfetchServerAsyncError and are not visible here.
func (o *Ouroboros) instrumentBlockfetchRequestRange(
	fn func(blockfetch.CallbackContext, ocommon.Point, ocommon.Point) error,
) func(blockfetch.CallbackContext, ocommon.Point, ocommon.Point) error {
	return func(
		ctx blockfetch.CallbackContext,
		start ocommon.Point,
		end ocommon.Point,
	) error {
		startTime := time.Now()
		err := fn(ctx, start, end)
		o.recordProtocolMessage("blockfetch", err, time.Since(startTime))
		// The instrumented callback's error passes through unchanged.
		return err
	}
}

func (o *Ouroboros) instrumentBlockfetchBlockRaw(
	fn func(blockfetch.CallbackContext, uint, []byte) error,
) func(blockfetch.CallbackContext, uint, []byte) error {
	return func(
		ctx blockfetch.CallbackContext,
		blockType uint,
		blockData []byte,
	) error {
		start := time.Now()
		err := fn(ctx, blockType, blockData)
		o.recordProtocolMessage("blockfetch", err, time.Since(start))
		// The instrumented callback's error passes through unchanged.
		return err
	}
}

func (o *Ouroboros) instrumentBlockfetchRangeDone(
	fn func(blockfetch.CallbackContext, error) error,
) func(blockfetch.CallbackContext, error) error {
	return func(ctx blockfetch.CallbackContext, rangeErr error) error {
		start := time.Now()
		err := fn(ctx, rangeErr)
		o.recordProtocolMessage("blockfetch", err, time.Since(start))
		// The instrumented callback's error passes through unchanged.
		return err
	}
}

// countBlockfetchRequestCompleted counts one terminal outcome of a request
// already counted in requestsIssued.
func (o *Ouroboros) countBlockfetchRequestCompleted(rangeErr error) {
	if o.blockfetchMetrics == nil {
		return
	}
	if rangeErr == nil {
		o.blockfetchMetrics.requestsCompletedOK.Inc()
	} else {
		o.blockfetchMetrics.requestsCompletedErr.Inc()
	}
}
