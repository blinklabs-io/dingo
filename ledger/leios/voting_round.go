// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package leios

import (
	"context"
	"errors"
	"fmt"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

func (m *VoteManager) cancelVotingRoundLocked() {
	if m.votingRoundCancel != nil {
		m.votingRoundCancel()
	}
	m.votingRoundCtx = nil
	m.votingRoundCancel = nil
}

// VoteValidationContext scopes speculative transaction validation to the
// current local voting round. Required certificate and ledger application
// validation must use their caller's context instead.
func (m *VoteManager) VoteValidationContext(
	parent context.Context,
	slot uint64,
	rbHash lcommon.Blake2b256,
) (context.Context, context.CancelFunc, error) {
	epoch, err := m.epochProvider.EpochForSlot(slot)
	if err != nil {
		return nil, nil, err
	}
	slotTimes, ok := m.slotProvider.(SlotTimeProvider)
	if !ok || m.votingParamsProvider == nil {
		return nil, nil, errors.New("leios voting timing unavailable")
	}
	hdr, vote, err := m.votingParamsProvider.LeiosVotingParameters(epoch)
	if err != nil {
		return nil, nil, err
	}
	if hdr <= 0 || vote <= 0 {
		return nil, nil, errors.New("invalid Leios voting periods")
	}
	start, err := slotTimes.SlotToTime(slot)
	if err != nil {
		return nil, nil, err
	}
	deadline := start.Add(3 * hdr).Add(vote)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.running || slot < m.votingRoundFloor ||
		slot != m.latestRbSlot || rbHash != m.latestRbHash {
		return nil, nil, fmt.Errorf("obsolete Leios voting round: %w",
			context.Canceled)
	}
	if !time.Now().Before(deadline) {
		return nil, nil, context.DeadlineExceeded
	}
	if m.votingRoundCtx == nil {
		m.votingRoundCtx, m.votingRoundCancel = context.WithCancel(
			context.Background(),
		)
	}
	ctx, cancel := context.WithDeadline(parent, deadline)
	stop := context.AfterFunc(m.votingRoundCtx, cancel)
	return ctx, func() { stop(); cancel() }, nil
}
