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

package ledger

import (
	"errors"
	"fmt"
)

// ErrRegisteredDepositMissing reports a registered stake account, stake pool
// or DRep whose deposit the ledger state does not hold. The reference ledger
// keeps a non-optional deposit for each of them, so the state is incomplete
// rather than the deposit being zero: a read fails instead of answering zero,
// which would refund or report an amount that was never paid. State written
// before deposits were recorded for every registration is rebuilt by
// resyncing the database.
var ErrRegisteredDepositMissing = errors.New(
	"registered entity has no recorded deposit; the ledger state is incomplete and the database must be resynced",
)

func registeredDepositMissing(kind string, id []byte) error {
	return fmt.Errorf("%w: %s %x", ErrRegisteredDepositMissing, kind, id)
}
