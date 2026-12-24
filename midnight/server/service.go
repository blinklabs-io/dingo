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

package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/midnight"
	midnightindexer "github.com/blinklabs-io/dingo/midnight/indexer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errAsOfTimestampOutOfRange marks a client-supplied
// as_of_timestamp_unix_millis that resolveTipBlock cannot convert to a
// non-negative int64 millisecond value. Converting it anyway (int64(v))
// would silently wrap into a negative timestamp and resolve to a bogus
// slot. GetStableBlock and GetLatestStableBlock check for this sentinel to
// return InvalidArgument instead of masking it as an internal failure or a
// "no such block" empty response.
var errAsOfTimestampOutOfRange = errors.New(
	"as_of_timestamp_unix_millis exceeds the supported range",
)

// The service struct is declared in server.go, where its db/slotTimer fields
// (used by the handlers below) sit alongside the metadata/blockNumberByHash
// fields used by the UTxO-event query handlers in midnight_state.go.
//
// db and slotTimer may be nil: the server can be started for health,
// reflection, and lifecycle purposes without them (see server.New). The
// implemented handlers guard on their required backends with checkDatabase /
// checkBlockBackends so a missing dependency yields a clean
// FailedPrecondition status rather than a nil-pointer panic. In production
// (node.go) both are always wired.

// checkDatabase returns a FailedPrecondition status when the service was
// constructed without a Database backend, which every implemented RPC needs.
func (s *service) checkDatabase() error {
	if s.db == nil {
		return status.Error(
			codes.FailedPrecondition,
			"midnight: database backend not configured",
		)
	}
	return nil
}

// checkBlockBackends returns a FailedPrecondition status when the service is
// missing either the Database or the SlotTimer that the block/stability RPCs
// require (they resolve epoch numbers and wall-clock timestamps).
func (s *service) checkBlockBackends() error {
	if err := s.checkDatabase(); err != nil {
		return err
	}
	if s.slotTimer == nil {
		return status.Error(
			codes.FailedPrecondition,
			"midnight: slot timer not configured",
		)
	}
	return nil
}

// internalError logs err's full detail server-side and returns a stable,
// generic codes.Internal status naming only op. Handlers must route every
// backend/decode/conversion failure through this rather than interpolating
// err into the client-facing message: %v on a raw error can carry
// driver-specific SQL text, file paths, or CBOR diagnostics that should
// never leave the process.
func (s *service) internalError(op string, err error) error {
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "request canceled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	}
	if s.logger != nil {
		s.logger.Error("midnight grpc: internal error", "op", op, "error", err)
	}
	return status.Errorf(codes.Internal, "%s failed", op)
}

// GetTechnicalCommitteeDatum returns the newest Technical Committee datum at
// or before the requested block number.
func (s *service) GetTechnicalCommitteeDatum(
	ctx context.Context,
	req *midnight.TechnicalCommitteeDatumRequest,
) (*midnight.TechnicalCommitteeDatumResponse, error) {
	if err := s.checkDatabase(); err != nil {
		return nil, err
	}
	datum, err := s.db.GetLatestMidnightGovernanceDatum(
		ctx,
		models.MidnightGovernanceDatumTypeTechnicalCommittee,
		req.GetBlockNumber(),
	)
	if err != nil {
		return nil, s.internalError("get technical committee datum", err)
	}
	if datum == nil {
		return nil, status.Error(
			codes.NotFound,
			"no technical committee datum at or before the requested block",
		)
	}
	return &midnight.TechnicalCommitteeDatumResponse{
		SourceBlockNumber: datum.BlockNumber,
		Datum:             datum.Datum,
	}, nil
}

// GetCouncilDatum returns the newest Council datum at or before the
// requested block number.
func (s *service) GetCouncilDatum(
	ctx context.Context,
	req *midnight.CouncilDatumRequest,
) (*midnight.CouncilDatumResponse, error) {
	if err := s.checkDatabase(); err != nil {
		return nil, err
	}
	datum, err := s.db.GetLatestMidnightGovernanceDatum(
		ctx,
		models.MidnightGovernanceDatumTypeCouncil,
		req.GetBlockNumber(),
	)
	if err != nil {
		return nil, s.internalError("get council datum", err)
	}
	if datum == nil {
		return nil, status.Error(
			codes.NotFound,
			"no council datum at or before the requested block",
		)
	}
	return &midnight.CouncilDatumResponse{
		SourceBlockNumber: datum.BlockNumber,
		Datum:             datum.Datum,
	}, nil
}

// GetAriadneParameters returns the newest Ariadne parameters at or before
// the requested epoch.
func (s *service) GetAriadneParameters(
	ctx context.Context,
	req *midnight.AriadneParametersRequest,
) (*midnight.AriadneParametersResponse, error) {
	if err := s.checkDatabase(); err != nil {
		return nil, err
	}
	params, err := s.db.GetMidnightAriadneParamsAtOrBeforeEpoch(
		ctx,
		req.GetEpoch(),
	)
	if err != nil {
		return nil, s.internalError("get ariadne parameters", err)
	}
	if params == nil {
		return nil, status.Error(
			codes.NotFound,
			"no ariadne parameters at or before the requested epoch",
		)
	}
	return &midnight.AriadneParametersResponse{
		SourceEpoch: params.Epoch,
		Datum:       params.Datum,
	}, nil
}

// GetEpochNonce returns the stored epoch nonce for the requested epoch.
func (s *service) GetEpochNonce(
	ctx context.Context,
	req *midnight.EpochNonceRequest,
) (*midnight.EpochNonceResponse, error) {
	if err := s.checkDatabase(); err != nil {
		return nil, err
	}
	epoch, err := s.db.GetEpoch(ctx, req.GetEpoch())
	if err != nil {
		return nil, s.internalError("get epoch", err)
	}
	if epoch == nil {
		return nil, status.Error(codes.NotFound, "epoch not found")
	}
	return &midnight.EpochNonceResponse{Nonce: epoch.Nonce}, nil
}

// errStakeNotIndexed answers a candidate request whose epoch stake
// distribution the IndexerDB does not hold yet; clients retry it.
var errStakeNotIndexed = status.Error(
	codes.Unavailable,
	"stake distribution for the requested epoch is not indexed yet",
)

// GetEpochCandidates returns the committee-candidate snapshot for the
// requested epoch along with the pool stake distribution captured at the
// same epoch boundary. It answers Unavailable while the IndexerDB has not
// reached the block the snapshot was taken at, since that epoch's stake
// distribution may not be written yet, and when the IndexerDB rolls back
// below that block while the response is being assembled.
func (s *service) GetEpochCandidates(
	ctx context.Context,
	req *midnight.EpochCandidatesRequest,
) (*midnight.EpochCandidatesResponse, error) {
	if err := s.checkDatabase(); err != nil {
		return nil, err
	}
	epoch := req.GetEpoch()
	var (
		entries        []midnightindexer.CandidateEntry
		registrations  map[candidateRegistrationKey]models.MidnightCommitteeCandidateRegistration
		stakeSnapshots []*models.PoolStakeSnapshot
	)
	err := s.db.ReadEpochCandidates(
		ctx,
		func(r EpochCandidatesReader) error {
			snapshot, err := r.GetMidnightEpochCandidatesByEpoch(epoch)
			if err != nil {
				return epochReadError{"get epoch candidates", err}
			}
			if snapshot == nil {
				return errNoCandidateSnapshot
			}
			entries, err = midnightindexer.DecodeEpochCandidatesCbor(
				snapshot.CandidatesCbor,
			)
			if err != nil {
				return epochReadError{"decode candidate snapshot", err}
			}
			registrations, err = candidateRegistrationsFor(r, entries)
			if err != nil {
				return epochReadError{
					"get committee candidate registrations",
					err,
				}
			}
			stakeSnapshots, err = r.GetPoolStakeSnapshotsByEpoch(
				epoch,
				models.PoolStakeSnapshotTypeMark,
			)
			if err != nil {
				return epochReadError{"get pool stake snapshots", err}
			}
			return nil
		},
	)
	if err != nil {
		if errors.Is(err, errCandidatesAboveTip) {
			return nil, errStakeNotIndexed
		}
		if errors.Is(err, errNoCandidateSnapshot) {
			return nil, status.Error(
				codes.NotFound,
				"no candidate snapshot for the requested epoch",
			)
		}
		if readErr, ok := errors.AsType[epochReadError](err); ok {
			return nil, s.internalError(readErr.op, readErr.err)
		}
		return nil, s.internalError("read epoch candidates", err)
	}
	candidates := make([]*midnight.EpochCandidate, len(entries))
	for i, entry := range entries {
		candidates[i] = &midnight.EpochCandidate{
			FullDatum:   entry.Datum,
			UtxoTxHash:  entry.TxHash,
			UtxoIndex:   entry.OutputIndex,
			EpochNumber: epoch,
		}
		reg, ok := registrations[candidateRegistrationKey{
			txHash:      string(entry.TxHash),
			outputIndex: entry.OutputIndex,
		}]
		if !ok {
			// Every candidate tracked in a snapshot was written via
			// processOutput's write-before-track path, which always inserts
			// a registration row first; a miss here means the row was lost
			// (e.g. a pre-migration snapshot). Report what we know rather
			// than failing the whole response.
			continue
		}
		candidates[i].BlockNumber = reg.BlockNumber
		candidates[i].SlotNumber = reg.SlotNumber
		candidates[i].TxIndex = reg.TxIndex
		inputs, err := midnightindexer.DecodeCandidateInputsCbor(
			reg.TxInputsCbor,
		)
		if err != nil {
			return nil, s.internalError("decode candidate tx inputs", err)
		}
		txInputs := make([]*midnight.UtxoId, len(inputs))
		for j, ref := range inputs {
			txInputs[j] = &midnight.UtxoId{TxHash: ref.TxHash, Index: ref.Index}
		}
		candidates[i].TxInputs = txInputs
	}

	// GetPoolStakeSnapshotsByEpoch does not guarantee row order; sort by pool
	// key hash so the response is deterministic across calls and backends.
	sort.Slice(stakeSnapshots, func(i, j int) bool {
		return string(stakeSnapshots[i].PoolKeyHash) <
			string(stakeSnapshots[j].PoolKeyHash)
	})
	stakeDistribution := make([]*midnight.StakePoolEntry, len(stakeSnapshots))
	for i, snap := range stakeSnapshots {
		stakeDistribution[i] = &midnight.StakePoolEntry{
			PoolHash: snap.PoolKeyHash,
			Stake:    uint64(snap.TotalStake),
		}
	}

	return &midnight.EpochCandidatesResponse{
		Candidates:        candidates,
		StakeDistribution: stakeDistribution,
	}, nil
}

// errNoCandidateSnapshot reports that no candidate snapshot exists for the
// requested epoch.
var errNoCandidateSnapshot = errors.New("no candidate snapshot")

// epochReadError names the step of the epoch candidates read that failed, so
// the caller can report it without exposing the cause.
type epochReadError struct {
	op  string
	err error
}

func (e epochReadError) Error() string { return e.op + ": " + e.err.Error() }

func (e epochReadError) Unwrap() error { return e.err }

// candidateRegistrationKey identifies a committee-candidate UTxO by its
// creating (tx_hash, output_index), matching how
// MidnightCommitteeCandidateRegistration rows are keyed.
type candidateRegistrationKey struct {
	txHash      string // string(txHash bytes), not hex — cheaper and just as hashable
	outputIndex uint32
}

// candidateRegistrationsFor batch-fetches the on-chain provenance for every
// entry's creating transaction and returns it keyed by (tx_hash,
// output_index) for O(1) lookup per candidate. A single query regardless of
// candidate count avoids one round trip per candidate.
func candidateRegistrationsFor(
	r EpochCandidatesReader,
	entries []midnightindexer.CandidateEntry,
) (map[candidateRegistrationKey]models.MidnightCommitteeCandidateRegistration, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(entries))
	txHashes := make([][]byte, 0, len(entries))
	for _, entry := range entries {
		key := string(entry.TxHash)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		txHashes = append(txHashes, entry.TxHash)
	}
	rows, err := r.GetMidnightCommitteeCandidateRegistrationsByTxHashes(
		txHashes,
	)
	if err != nil {
		return nil, err
	}
	byKey := make(
		map[candidateRegistrationKey]models.MidnightCommitteeCandidateRegistration,
		len(rows),
	)
	for _, row := range rows {
		byKey[candidateRegistrationKey{
			txHash:      string(row.TxHash),
			outputIndex: row.OutputIndex,
		}] = row
	}
	return byKey, nil
}

// GetBlockByHash returns metadata for the block with the requested hash.
func (s *service) GetBlockByHash(
	ctx context.Context,
	req *midnight.BlockByHashRequest,
) (*midnight.BlockByHashResponse, error) {
	if err := s.checkBlockBackends(); err != nil {
		return nil, err
	}
	blk, err := s.db.BlockByHash(ctx, req.GetBlockHash())
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return nil, status.Error(codes.NotFound, "block not found")
		}
		return nil, s.internalError("get block by hash", err)
	}
	decoded, err := blk.Decode()
	if err != nil {
		return nil, s.internalError("decode block", err)
	}
	epoch, err := s.epochForSlot(ctx, blk.Slot)
	if err != nil {
		return nil, s.internalError("resolve epoch", err)
	}
	ts, err := s.slotTimer.SlotToTime(blk.Slot)
	if err != nil {
		return nil, s.internalError("resolve block timestamp", err)
	}
	blockNumber, err := checkedUint32(blk.Number)
	if err != nil {
		return nil, s.internalError("convert block number", err)
	}
	txCount, err := checkedUint32(uint64(len(decoded.Transactions())))
	if err != nil {
		return nil, s.internalError("convert tx count", err)
	}
	epochNumber, err := checkedUint32(epoch.EpochId)
	if err != nil {
		return nil, s.internalError("convert epoch number", err)
	}
	return &midnight.BlockByHashResponse{
		BlockNumber:        blockNumber,
		TxCount:            txCount,
		BlockTimestampUnix: ts.Unix(),
		EpochNumber:        epochNumber,
		SlotNumber:         blk.Slot,
	}, nil
}

// GetLatestBlock returns the current chain tip.
func (s *service) GetLatestBlock(
	ctx context.Context,
	_ *midnight.LatestBlockRequest,
) (*midnight.LatestBlockResponse, error) {
	if err := s.checkBlockBackends(); err != nil {
		return nil, err
	}
	blocks, err := s.db.BlocksRecent(ctx, 1)
	if err != nil {
		return nil, s.internalError("get latest block", err)
	}
	if len(blocks) == 0 {
		return nil, status.Error(codes.NotFound, "no blocks in chain yet")
	}
	pb, err := s.buildBlock(ctx, blocks[0])
	if err != nil {
		return nil, s.internalError("build block", err)
	}
	return &midnight.LatestBlockResponse{Block: pb}, nil
}

// GetStableBlock returns the requested block, or an empty response when the
// block is not yet at or beyond the requested stability offset behind the
// chain tip (or the tip as of AsOfTimestampUnixMillis, when set).
func (s *service) GetStableBlock(
	ctx context.Context,
	req *midnight.StableBlockRequest,
) (*midnight.StableBlockResponse, error) {
	if err := s.checkBlockBackends(); err != nil {
		return nil, err
	}
	blk, err := s.db.BlockByHash(ctx, req.GetBlockHash())
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return nil, status.Error(codes.NotFound, "block not found")
		}
		return nil, s.internalError("get block by hash", err)
	}
	tip, err := s.resolveTipBlock(ctx, req.GetAsOfTimestampUnixMillis())
	if err != nil {
		switch {
		case errors.Is(err, models.ErrBlockNotFound):
			return &midnight.StableBlockResponse{}, nil
		case errors.Is(err, errAsOfTimestampOutOfRange):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		default:
			return nil, s.internalError("resolve chain tip", err)
		}
	}
	// The slot comparison catches a Byron epoch boundary block after the tip:
	// it shares the tip's number, so the number check alone passes it.
	if tip.Slot < blk.Slot || tip.Number < blk.Number ||
		tip.Number-blk.Number < uint64(req.GetStabilityOffset()) {
		return &midnight.StableBlockResponse{}, nil
	}
	// The hash lookup also finds blocks a rollback replaced, and the tip
	// lookup is a separate read. Confirm blk is still the canonical block at
	// its own index after the tip is known. A lookup by number would not do:
	// a Byron epoch boundary block shares its number with the block before it.
	canonical, err := s.db.IsCanonicalBlock(ctx, blk.Hash)
	if err != nil {
		return nil, s.internalError("check canonical block", err)
	}
	if !canonical {
		return &midnight.StableBlockResponse{}, nil
	}
	pb, err := s.buildBlock(ctx, blk)
	if err != nil {
		return nil, s.internalError("build block", err)
	}
	return &midnight.StableBlockResponse{Block: pb}, nil
}

// GetLatestStableBlock returns the newest block that is at least
// StabilityOffset blocks behind the chain tip (or the tip as of
// AsOfTimestampUnixMillis, when set), or an empty response when no block is
// stable yet.
func (s *service) GetLatestStableBlock(
	ctx context.Context,
	req *midnight.LatestStableBlockRequest,
) (*midnight.LatestStableBlockResponse, error) {
	if err := s.checkBlockBackends(); err != nil {
		return nil, err
	}
	tip, err := s.resolveTipBlock(ctx, req.GetAsOfTimestampUnixMillis())
	if err != nil {
		switch {
		case errors.Is(err, models.ErrBlockNotFound):
			return &midnight.LatestStableBlockResponse{}, nil
		case errors.Is(err, errAsOfTimestampOutOfRange):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		default:
			return nil, s.internalError("resolve chain tip", err)
		}
	}
	offset := uint64(req.GetStabilityOffset())
	if tip.Number < offset {
		return &midnight.LatestStableBlockResponse{}, nil
	}
	blk, err := s.db.BlockByNumber(ctx, tip.Number-offset)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return &midnight.LatestStableBlockResponse{}, nil
		}
		return nil, s.internalError("get block by number", err)
	}
	pb, err := s.buildBlock(ctx, blk)
	if err != nil {
		return nil, s.internalError("build block", err)
	}
	return &midnight.LatestStableBlockResponse{Block: pb}, nil
}

// resolveTipBlock returns the current chain tip, or, when asOfMillis is
// non-zero, the latest block at or before that wall-clock time.
func (s *service) resolveTipBlock(ctx context.Context, asOfMillis uint64) (models.Block, error) {
	if asOfMillis == 0 {
		blocks, err := s.db.BlocksRecent(ctx, 1)
		if err != nil {
			return models.Block{}, err
		}
		if len(blocks) == 0 {
			return models.Block{}, models.ErrBlockNotFound
		}
		return blocks[0], nil
	}
	// asOfMillis is client-supplied and unsigned: a value above
	// math.MaxInt64 would wrap to a negative int64 below and resolve to a
	// bogus slot instead of the far-future time it actually encodes. Reject
	// it rather than let it wrap; the wire domain otherwise fits int64
	// until year 292277026596.
	if asOfMillis > math.MaxInt64 {
		return models.Block{}, errAsOfTimestampOutOfRange
	}
	asOf := time.UnixMilli(int64(asOfMillis))
	slot, err := s.slotTimer.TimeToSlot(asOf)
	if err != nil {
		return models.Block{}, fmt.Errorf(
			"resolve slot for as-of timestamp: %w",
			err,
		)
	}
	return s.db.BlockBeforeSlot(ctx, slot+1)
}

// buildBlock converts a stored block into the shared MidnightState Block
// message, resolving its epoch number and wall-clock timestamp.
func (s *service) buildBlock(
	ctx context.Context,
	blk models.Block,
) (*midnight.Block, error) {
	epoch, err := s.epochForSlot(ctx, blk.Slot)
	if err != nil {
		return nil, err
	}
	ts, err := s.slotTimer.SlotToTime(blk.Slot)
	if err != nil {
		return nil, fmt.Errorf(
			"resolve timestamp for slot %d: %w",
			blk.Slot,
			err,
		)
	}
	blockNumber, err := checkedUint32(blk.Number)
	if err != nil {
		return nil, fmt.Errorf("convert block number: %w", err)
	}
	epochNumber, err := checkedUint32(epoch.EpochId)
	if err != nil {
		return nil, fmt.Errorf("convert epoch number: %w", err)
	}
	timestampUnix, err := checkedUint64(ts.Unix())
	if err != nil {
		return nil, fmt.Errorf("convert block timestamp: %w", err)
	}
	return &midnight.Block{
		BlockNumber:        blockNumber,
		BlockHash:          blk.Hash,
		EpochNumber:        epochNumber,
		SlotNumber:         blk.Slot,
		BlockTimestampUnix: timestampUnix,
	}, nil
}

// epochForSlot resolves the epoch containing slot from the stored epoch
// cache.
func (s *service) epochForSlot(
	ctx context.Context,
	slot uint64,
) (*models.Epoch, error) {
	epoch, err := s.db.GetEpochBySlot(ctx, slot)
	if err != nil {
		return nil, fmt.Errorf("resolve epoch for slot %d: %w", slot, err)
	}
	if epoch == nil {
		return nil, fmt.Errorf("no epoch known for slot %d", slot)
	}
	return epoch, nil
}

// checkedUint32 converts a uint64 to the Midnight protocol's fixed uint32
// wire representation, rejecting a value that would silently wrap. Block,
// epoch, and transaction counts stay well under 2^32 for any real Cardano
// chain; a value that doesn't fit means the source counter is corrupt, not
// that this check is overly cautious.
func checkedUint32(v uint64) (uint32, error) {
	if v > math.MaxUint32 {
		return 0, fmt.Errorf("value %d exceeds uint32 range", v)
	}
	return uint32(v), nil
}

// checkedUint64 converts a unix-seconds timestamp to uint64, rejecting a
// negative value rather than letting it silently wrap into a huge unsigned
// number. Every post-genesis Cardano block has a non-negative timestamp; a
// negative value here means slotTimer returned bad data.
func checkedUint64(v int64) (uint64, error) {
	if v < 0 {
		return 0, fmt.Errorf("timestamp %d is negative", v)
	}
	return uint64(v), nil
}
