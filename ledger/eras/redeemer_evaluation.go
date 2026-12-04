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
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// RedeemerFailure is a redeemer whose script could not be run or did not
// succeed during transaction evaluation.
type RedeemerFailure struct {
	// Key names the failed redeemer by tag and index.
	Key lcommon.RedeemerKey
	// Err is why the redeemer failed.
	Err error
}

// Error names the redeemer and the failure.
func (f RedeemerFailure) Error() string {
	return fmt.Sprintf(
		"%s redeemer %d: %v",
		redeemerTagName(f.Key.Tag),
		f.Key.Index,
		f.Err,
	)
}

// Unwrap returns the redeemer's failure.
func (f RedeemerFailure) Unwrap() error {
	return f.Err
}

// RedeemerEvaluationError is returned by an EvaluateTxFunc when one or more
// redeemers fail. Every redeemer is evaluated even after one fails, so the
// error lists each failure and carries the execution units of the redeemers
// that succeeded.
type RedeemerEvaluationError struct {
	// Failures lists the failed redeemers, ordered by tag then index.
	Failures []RedeemerFailure
	// Evaluated holds the execution units of every redeemer that succeeded.
	Evaluated map[lcommon.RedeemerKey]lcommon.ExUnits
}

// Error joins the failures' messages.
func (e *RedeemerEvaluationError) Error() string {
	msgs := make([]string, len(e.Failures))
	for i, f := range e.Failures {
		msgs[i] = f.Error()
	}
	return strings.Join(msgs, "; ")
}

// Unwrap returns the failures, so errors.Is and errors.As reach each
// redeemer's own error.
func (e *RedeemerEvaluationError) Unwrap() []error {
	ret := make([]error, len(e.Failures))
	for i, f := range e.Failures {
		ret[i] = f
	}
	return ret
}

// redeemerFailures collects per-redeemer failures while an evaluator keeps
// running the remaining redeemers.
type redeemerFailures struct {
	list []RedeemerFailure
}

func (f *redeemerFailures) add(
	tag lcommon.RedeemerTag,
	index uint32,
	err error,
) {
	f.list = append(f.list, RedeemerFailure{
		Key: lcommon.RedeemerKey{Tag: tag, Index: index},
		Err: err,
	})
}

// addExecuted records a redeemer whose script ran and failed, and returns
// total plus the units the script consumed before failing. Charging them keeps
// the budget left for later redeemers the same as if the script had succeeded.
func (f *redeemerFailures) addExecuted(
	total lcommon.ExUnits,
	used lcommon.ExUnits,
	tag lcommon.RedeemerTag,
	index uint32,
	err error,
) (lcommon.ExUnits, error) {
	f.add(tag, index, err)
	return SafeAddExUnits(total, used)
}

// result returns a *RedeemerEvaluationError when any redeemer failed, with a
// copy of the succeeded redeemers' units, and nil otherwise.
func (f *redeemerFailures) result(
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
) error {
	if len(f.list) == 0 {
		return nil
	}
	failures := slices.Clone(f.list)
	slices.SortStableFunc(failures, func(a, b RedeemerFailure) int {
		return cmp.Or(
			cmp.Compare(a.Key.Tag, b.Key.Tag),
			cmp.Compare(a.Key.Index, b.Key.Index),
		)
	})
	return &RedeemerEvaluationError{
		Failures:  failures,
		Evaluated: maps.Clone(evaluated),
	}
}

func redeemerTagName(tag lcommon.RedeemerTag) string {
	switch tag {
	case lcommon.RedeemerTagSpend:
		return "spend"
	case lcommon.RedeemerTagMint:
		return "mint"
	case lcommon.RedeemerTagCert:
		return "cert"
	case lcommon.RedeemerTagReward:
		return "reward"
	case lcommon.RedeemerTagVoting:
		return "vote"
	case lcommon.RedeemerTagProposing:
		return "propose"
	case lcommon.RedeemerTagGuarding:
		return "guard"
	}
	return fmt.Sprintf("tag %d", tag)
}
