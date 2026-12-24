//go:build linux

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

package experiment

import (
	"context"
	"errors"
	"time"
)

func samplingReadContext(
	parent context.Context,
	start time.Time,
	budgetNS int64,
) (context.Context, context.CancelFunc) {
	return context.WithDeadline(
		context.WithoutCancel(parent),
		start.Add(time.Duration(budgetNS)),
	)
}

func samplingReadBudgetError(start, end time.Time, budgetNS int64) error {
	if end.Before(start) {
		return errors.New("sampler read ends before it starts")
	}
	if end.Sub(start) > time.Duration(budgetNS) {
		return context.DeadlineExceeded
	}
	return nil
}
