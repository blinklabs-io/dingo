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

package blockfrost

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Blockfrost reports a deposit only for registrations; every deregistration,
// Shelley or Conway with an explicit refund, carries a null deposit.
func TestAccountRegistrationDeposit(t *testing.T) {
	t.Parallel()
	refund := uint64(2_000_000)
	assert.Nil(t, accountRegistrationDeposit("deregistered", nil))
	assert.Nil(t, accountRegistrationDeposit("deregistered", &refund))

	deposit := accountRegistrationDeposit("registered", &refund)
	require.NotNil(t, deposit)
	assert.Equal(t, "2000000", *deposit)
	unknown := accountRegistrationDeposit("registered", nil)
	require.NotNil(t, unknown)
	assert.Equal(t, "0", *unknown)

	body, err := json.Marshal(AccountRegistrationHistoryResponse{
		Action: "deregistered",
	})
	require.NoError(t, err)
	assert.Contains(t, string(body), `"deposit":null`)
}
