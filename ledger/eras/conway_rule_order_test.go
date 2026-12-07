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

package eras

import (
	"errors"
	"fmt"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every upstream Conway rule needs a ledger position; a rule added upstream
// would otherwise sort after the UTXOS failures.
func TestConwayLedgerRuleOrderCoversUpstreamRules(t *testing.T) {
	t.Parallel()
	descriptors := conway.UtxoValidationRuleDescriptors()
	listed := map[lcommon.UtxoValidationRuleId]bool{}
	for _, id := range conwayLedgerRuleOrder {
		assert.False(t, listed[id], "rule %q listed twice", id)
		listed[id] = true
	}
	for _, descriptor := range descriptors {
		assert.True(
			t,
			listed[descriptor.Id],
			"rule %q has no ledger position",
			descriptor.Id,
		)
	}
	assert.Len(t, conwayLedgerRuleOrder, len(descriptors))
}

func TestWithoutReportedBadInputs(t *testing.T) {
	t.Parallel()
	unknown := rejectionTestInput(0x02)
	other := rejectionTestInput(0x03)
	badInputs := badInputKeys([]rankedRuleFailure{{
		err: fmt.Errorf("rule 0: %w", shelley.BadInputsUtxoError{
			Inputs: []lcommon.TransactionInput{unknown},
		}),
	}})
	unrelated := errors.New("unrelated failure")
	reported := fmt.Errorf("rule 34: %w", lcommon.InputResolutionError{
		Input: unknown,
		Err:   errors.New("not found"),
	})
	reportedRef := fmt.Errorf(
		"fee: %w",
		lcommon.ReferenceInputResolutionError{
			Input: unknown,
			Err:   errors.New("not found"),
		},
	)
	unreported := lcommon.InputResolutionError{
		Input: other,
		Err:   errors.New("not found"),
	}

	reportedPtr := fmt.Errorf("rule 34: %w", &lcommon.InputResolutionError{
		Input: unknown,
		Err:   errors.New("not found"),
	})
	reportedRefPtr := fmt.Errorf(
		"fee: %w",
		&lcommon.ReferenceInputResolutionError{
			Input: unknown,
			Err:   errors.New("not found"),
		},
	)
	unreportedPtr := &lcommon.InputResolutionError{
		Input: other,
		Err:   errors.New("not found"),
	}

	assert.NoError(t, withoutReportedBadInputs(reported, badInputs))
	assert.NoError(t, withoutReportedBadInputs(reportedRef, badInputs))
	assert.NoError(t, withoutReportedBadInputs(reportedPtr, badInputs))
	assert.NoError(t, withoutReportedBadInputs(reportedRefPtr, badInputs))
	assert.Equal(
		t,
		error(unreportedPtr),
		withoutReportedBadInputs(unreportedPtr, badInputs),
	)
	assert.Equal(
		t,
		unreported,
		withoutReportedBadInputs(unreported, badInputs),
	)
	assert.Equal(t, unrelated, withoutReportedBadInputs(unrelated, badInputs))
	assert.Equal(t, reported, withoutReportedBadInputs(reported, nil))

	joined := withoutReportedBadInputs(
		errors.Join(reported, unrelated),
		badInputs,
	)
	require.Error(t, joined)
	assert.ErrorIs(t, joined, unrelated)
	assert.NotErrorIs(t, joined, lcommon.ErrInputResolution)

	assert.NoError(t, withoutReportedBadInputs(
		errors.Join(reported, reportedRefPtr),
		badInputs,
	))

	// A join wrapped in context is left whole: its resolution cause may sit
	// beside others that the wrapper's text describes.
	wrapped := fmt.Errorf("rule: %w", errors.Join(reported, unrelated))
	assert.Equal(t, wrapped, withoutReportedBadInputs(wrapped, badInputs))
}
