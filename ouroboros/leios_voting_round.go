// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package ouroboros

import (
	"context"
	"errors"

	"github.com/blinklabs-io/dingo/ledger"
)

func leiosVoteValidationOutcome(err error) string {
	switch {
	case err == nil:
		return "valid"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, ledger.ErrInvalidLeiosEndorserBlockTransactions):
		return "invalid"
	case errors.Is(err, ledger.ErrLeiosValidationParentUnavailable):
		return "parent_unavailable"
	case errors.Is(err, ledger.ErrLeiosValidationParentSuperseded):
		return "parent_superseded"
	default:
		return "local_error"
	}
}
