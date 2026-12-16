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
	"fmt"
	"testing"

	dingomempool "github.com/blinklabs-io/dingo/mempool"
	"github.com/stretchr/testify/require"
)

// The mempool defers its overlay rebuild on a superseded validation only if
// it can recognise the ledger's superseded-parent error.
func TestLeiosParentSupersededIsMempoolValidationSuperseded(t *testing.T) {
	t.Parallel()
	err := fmt.Errorf("validate: %w", ErrLeiosValidationParentSuperseded)
	require.ErrorIs(t, err, dingomempool.ErrValidationSuperseded)
}
