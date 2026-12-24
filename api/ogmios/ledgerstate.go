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

package ogmios

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"strings"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// LedgerStateSource opens the ledger states that the queryLedgerState methods
// read.
type LedgerStateSource interface {
	// Acquire freezes the ledger at point, or at the chain tip when point is
	// nil. The returned state must be closed.
	//
	// It returns ErrLedgerPointNotOnChain or ErrLedgerStateTooOld when the
	// ledger cannot serve point.
	Acquire(ctx context.Context, point *ChainPoint) (LedgerState, error)
}

// LedgerState is one frozen ledger. Every method answers from the same chain
// point, however much the chain moves while the client holds it.
type LedgerState interface {
	// Point is the chain point the state answers for.
	Point(ctx context.Context) (ChainPoint, error)
	// BlockHeight is the block number at the state's point. ok is false at
	// the origin, before any block.
	BlockHeight(ctx context.Context) (height uint64, ok bool, err error)
	// StartTime is the network's system start.
	StartTime(ctx context.Context) (time.Time, error)
	// Epoch is the epoch number the state is in. It returns
	// ErrLedgerUnavailableInEra for an era the ledger keeps no epochs for.
	Epoch(ctx context.Context) (uint64, error)
	// EraStart is where the state's era begins.
	EraStart(ctx context.Context) (EraBound, error)
	// EraSummaries lists every known era, oldest first.
	EraSummaries(ctx context.Context) ([]EraSummary, error)
	// ProtocolParameters are the parameters in force in the state's era. It
	// returns ErrLedgerUnavailableInEra for an era that has none.
	ProtocolParameters(ctx context.Context) (ProtocolParameters, error)
	// TreasuryAndReserves are the balances of the two pots.
	TreasuryAndReserves(ctx context.Context) (TreasuryAndReserves, error)
	// Nonces are the values that feed the leader election.
	Nonces(ctx context.Context) (Nonces, error)
	// LiveStakeDistribution is each stake pool's share of the stake.
	LiveStakeDistribution(ctx context.Context) ([]PoolStake, error)
	// ProjectedRewards are the rewards the request's subjects can expect from
	// each pool were the pools saturated. When two entries share a Key, the
	// later one is what the reply carries.
	ProjectedRewards(
		ctx context.Context,
		request ProjectedRewardsRequest,
	) ([]ProjectedReward, error)
	// UTxO is the unspent outputs the request selects, in any order.
	UTxO(ctx context.Context, request UTxORequest) ([]UTxO, error)
	// RewardAccounts is what the ledger holds for the credentials.
	RewardAccounts(
		ctx context.Context,
		credentials []StakeCredential,
	) (RewardAccounts, error)
	// RewardsProvenance is the reward calculation carried out during the
	// state's epoch.
	RewardsProvenance(ctx context.Context) (RewardsProvenance, error)
	// StakePools are the registered pools the request selects. It returns
	// ErrLedgerUnavailableInEra when stake is asked for before Conway.
	StakePools(
		ctx context.Context,
		request StakePoolsRequest,
	) ([]StakePool, error)
	// StakePoolsPerformances are the reward calculation's inputs for every
	// pool.
	StakePoolsPerformances(ctx context.Context) (StakePoolsPerformances, error)
	// OperationalCertificates is the highest operational certificate counter
	// the chain has accepted from each pool.
	OperationalCertificates(
		ctx context.Context,
	) (map[lcommon.Blake2b224]uint64, error)
	// Constitution is the constitution in force. It returns
	// ErrLedgerUnavailableInEra before Conway.
	Constitution(ctx context.Context) (Constitution, error)
	// ConstitutionalCommittee is the committee and each member's standing.
	// It returns ErrLedgerUnavailableInEra before Conway.
	ConstitutionalCommittee(ctx context.Context) (ConstitutionalCommittee, error)
	// GovernanceProposals are the proposals under vote, in the order the
	// ledger keeps them. It returns ErrLedgerUnavailableInEra before Conway.
	GovernanceProposals(ctx context.Context) ([]GovernanceProposal, error)
	// DelegateRepresentatives answers the DRep delegation, state and stake
	// queries for the given credentials and the two predefined DReps, or for
	// every DRep when credentials is empty. It returns
	// ErrLedgerUnavailableInEra before Conway.
	DelegateRepresentatives(
		ctx context.Context,
		credentials []lcommon.Credential,
	) (DelegateRepresentatives, error)
	// Close releases the state and everything it holds back.
	Close()
}

// EraBound is where an era starts or ends.
type EraBound struct {
	// Picoseconds is the time since the network's start.
	Picoseconds *big.Int
	Slot        uint64
	Epoch       uint64
}

// EraParameters are the slotting rules of one era.
type EraParameters struct {
	EpochLength uint64
	// SlotLengthMilliseconds is the length of one slot.
	SlotLengthMilliseconds uint64
	// SafeZone is the number of slots from the tip within which no hard fork
	// can happen. Nil means the era's end is not bounded by one.
	SafeZone *uint64
}

// EraSummary is the slotting of one era. End is nil while the era has no
// known end.
type EraSummary struct {
	Start      EraBound
	End        *EraBound
	Parameters EraParameters
}

var (
	// ErrLedgerPointNotOnChain is returned by LedgerStateSource.Acquire for a
	// point that is not on the chain.
	ErrLedgerPointNotOnChain = errors.New("point is not on the chain")
	// ErrLedgerStateTooOld is returned by LedgerStateSource.Acquire for a
	// point older than the ledger keeps state for.
	ErrLedgerStateTooOld = errors.New("point is older than the ledger keeps")
	// ErrLedgerStateExpired is returned by a LedgerState whose point the
	// ledger no longer holds.
	ErrLedgerStateExpired = errors.New("acquired ledger state expired")
	// ErrLedgerUnavailableInEra is returned by a LedgerState asked a question
	// its era cannot answer.
	ErrLedgerUnavailableInEra = errors.New("unavailable in the current era")
)

// ledgerStateHeldMethods are the methods that keep a ledger state between
// requests, which an HTTP POST does not outlive.
var ledgerStateHeldMethods = []string{
	"acquireLedgerState",
	"releaseLedgerState",
}

var errLedgerStateUnavailable = errors.New("ledger state queries unavailable")

const (
	ledgerStateProtocol = "ledgerState"

	// codeAcquireFailed answers an acquireLedgerState the ledger cannot
	// serve.
	codeAcquireFailed = 2000
	// codeUnavailableInEra answers a query the acquired era has no answer
	// for.
	codeUnavailableInEra = 2002
	// codeAcquiredExpired answers a query on a state the ledger let go of.
	codeAcquiredExpired = 2003
)

// ledgerState is one connection's ledger state queries. Its connection calls
// it from one goroutine at a time, as the ledgerState protocol's requests are
// answered in order.
type ledgerState struct {
	source LedgerStateSource
	// genesis answers queryNetwork/genesisConfiguration, which needs no
	// acquired state.
	genesis GenesisSource
	// held is the state acquireLedgerState froze, if any.
	held LedgerState
}

func (l *ledgerState) register(
	methods map[string]rpcMethod,
	protocols map[string]string,
) {
	for name, method := range map[string]rpcMethod{
		"acquireLedgerState":            l.acquire,
		"releaseLedgerState":            l.releaseState,
		"queryLedgerState/tip":          l.tip,
		"queryLedgerState/epoch":        l.epoch,
		"queryLedgerState/eraStart":     l.eraStart,
		"queryLedgerState/eraSummaries": l.eraSummaries,

		"queryLedgerState/protocolParameters":    l.protocolParameters,
		"queryLedgerState/treasuryAndReserves":   l.treasuryAndReserves,
		"queryLedgerState/nonces":                l.nonces,
		"queryLedgerState/liveStakeDistribution": l.liveStakeDistribution,
		"queryLedgerState/projectedRewards":      l.projectedRewards,

		"queryLedgerState/stakePools":              l.stakePools,
		"queryLedgerState/stakePoolsPerformances":  l.stakePoolsPerformances,
		"queryLedgerState/operationalCertificates": l.operationalCertificates,

		"queryLedgerState/utxo":                    l.utxo,
		"queryLedgerState/rewardAccountSummaries":  l.rewardAccountSummaries,
		"queryLedgerState/rewardsProvenance":       l.rewardsProvenance,
		"queryLedgerState/constitution":            l.constitution,
		"queryLedgerState/constitutionalCommittee": l.constitutionalCommittee,
		"queryLedgerState/governanceProposals":     l.governanceProposals,
		"queryLedgerState/delegateRepresentatives": l.delegateRepresentatives,
		"queryLedgerState/dump":                    l.dump,

		"queryNetwork/tip":         l.tip,
		"queryNetwork/blockHeight": l.blockHeight,
		"queryNetwork/startTime":   l.startTime,

		"queryNetwork/genesisConfiguration": l.genesisConfiguration,
	} {
		methods[name] = method
		protocols[name] = ledgerStateProtocol
	}
}

// release closes the held state when the connection ends.
func (l *ledgerState) release() {
	if l.held != nil {
		l.held.Close()
		l.held = nil
	}
}

func (l *ledgerState) acquire(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	point, fault := decodeAcquireParams(raw)
	if fault != nil {
		return nil, fault
	}
	if l.source == nil {
		return nil, internalError(errLedgerStateUnavailable)
	}
	// A new acquisition replaces the held state, and it is not kept when the
	// new one fails.
	l.release()
	state, err := l.source.Acquire(ctx, &point)
	if err != nil {
		return nil, acquireFailure(err)
	}
	acquired, err := state.Point(ctx)
	if err != nil {
		state.Close()
		return nil, internalError(err)
	}
	l.held = state
	return map[string]any{
		"acquired": "ledgerState",
		"point":    encodeChainPoint(acquired),
	}, nil
}

func (l *ledgerState) releaseState(
	context.Context,
	json.RawMessage,
) (any, *rpcError) {
	l.release()
	return map[string]any{"released": "ledgerState"}, nil
}

func decodeAcquireParams(raw json.RawMessage) (ChainPoint, *rpcError) {
	params, fault := paramsObject(raw)
	if fault != nil {
		return ChainPoint{}, fault
	}
	value, ok := params["point"]
	if !ok || string(value) == "null" {
		return ChainPoint{}, paramsRejected(`field "point" not found`)
	}
	return decodeChainPoint(value, "")
}

func acquireFailure(err error) *rpcError {
	var reason string
	switch {
	case errors.Is(err, ErrLedgerPointNotOnChain):
		reason = "Target doesn't or no longer exist."
	case errors.Is(err, ErrLedgerStateTooOld):
		reason = "Target point is too old."
	default:
		return internalError(err)
	}
	return &rpcError{
		Code:    codeAcquireFailed,
		Message: "Failed to acquire requested point.",
		Data:    reason,
	}
}

// query runs fn on the held state, or on the tip's state when none is held.
func (l *ledgerState) query(
	ctx context.Context,
	fn func(LedgerState) (any, error),
) (any, *rpcError) {
	if l.source == nil {
		return nil, internalError(errLedgerStateUnavailable)
	}
	state := l.held
	if state == nil {
		var err error
		state, err = l.source.Acquire(ctx, nil)
		if err != nil {
			return nil, internalError(err)
		}
		defer state.Close()
	}
	result, err := fn(state)
	switch {
	case errors.Is(err, ErrLedgerUnavailableInEra):
		return nil, &rpcError{
			Code:    codeUnavailableInEra,
			Message: "Query unavailable in the current era.",
		}
	case errors.Is(err, ErrLedgerStateExpired):
		reason := "Acquired point no longer exist."
		if errors.Is(err, ErrLedgerStateTooOld) {
			reason = "Acquired point is now too old."
		}
		return nil, &rpcError{
			Code:    codeAcquiredExpired,
			Message: "Cannot perform query from previously acquired point.",
			Data:    reason,
		}
	case err != nil:
		return nil, internalError(err)
	}
	return result, nil
}

// noQueryParams accepts the absence of params, as Ogmios does for a query that
// takes none, and rejects any that carry something.
func noQueryParams(raw json.RawMessage, query string) *rpcError {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(raw, &params) != nil || params == nil {
		return paramsRejected(
			"Error in $.params: parsing " + query + " failed, expected " +
				"Object, but encountered " + jsonKind(raw),
		)
	}
	if len(params) > 0 {
		return paramsRejected("Error in $.params: empty")
	}
	return nil
}

func (l *ledgerState) tip(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "tip"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		point, err := state.Point(ctx)
		if err != nil {
			return nil, err
		}
		return encodeChainPoint(point), nil
	})
}

func (l *ledgerState) blockHeight(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "blockHeight"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		height, ok, err := state.BlockHeight(ctx)
		if err != nil {
			return nil, err
		}
		if !ok {
			return "origin", nil
		}
		return height, nil
	})
}

func (l *ledgerState) startTime(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "startTime"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		start, err := state.StartTime(ctx)
		if err != nil {
			return nil, err
		}
		return encodeUTCTime(start), nil
	})
}

// encodeUTCTime writes t in ISO 8601 in UTC, with fractional seconds only
// when there are any.
func encodeUTCTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func (l *ledgerState) epoch(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "epoch"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		return state.Epoch(ctx)
	})
}

func (l *ledgerState) eraStart(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "eraStart"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		bound, err := state.EraStart(ctx)
		if err != nil {
			return nil, err
		}
		return encodeEraBound(bound), nil
	})
}

func (l *ledgerState) eraSummaries(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "eraSummaries"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		summaries, err := state.EraSummaries(ctx)
		if err != nil {
			return nil, err
		}
		encoded := make([]any, len(summaries))
		for i, summary := range summaries {
			encoded[i] = encodeEraSummary(summary)
		}
		return encoded, nil
	})
}

func encodeEraSummary(summary EraSummary) any {
	encoded := map[string]any{
		"start": encodeEraBound(summary.Start),
		"parameters": map[string]any{
			"epochLength": summary.Parameters.EpochLength,
			"slotLength": map[string]any{
				"milliseconds": summary.Parameters.SlotLengthMilliseconds,
			},
			"safeZone": summary.Parameters.SafeZone,
		},
	}
	if summary.End != nil {
		encoded["end"] = encodeEraBound(*summary.End)
	}
	return encoded
}

func encodeEraBound(bound EraBound) any {
	return map[string]any{
		"time":  map[string]any{"seconds": secondsOf(bound.Picoseconds)},
		"slot":  bound.Slot,
		"epoch": bound.Epoch,
	}
}

// secondsOf renders picoseconds as seconds without rounding: whole seconds
// are an integer, any other time a decimal.
func secondsOf(picoseconds *big.Int) json.Number {
	if picoseconds == nil {
		return "0"
	}
	const perSecond = 1_000_000_000_000
	whole, rest := new(big.Int).QuoRem(
		picoseconds, big.NewInt(perSecond), new(big.Int),
	)
	if rest.Sign() == 0 {
		return json.Number(whole.String())
	}
	fraction := strings.TrimRight(
		strings.Repeat("0", 12-len(rest.String()))+rest.String(), "0",
	)
	return json.Number(whole.String() + "." + fraction)
}
