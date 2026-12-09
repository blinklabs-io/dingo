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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Blockfrost names the predefined DReps drep_always_abstain and
// drep_always_no_confidence in account_content, the same identifiers its
// /governance/dreps routes accept.
func TestAccountDrepIDPredefinedNames(t *testing.T) {
	t.Parallel()
	abstain := accountDrepID(nil, models.DrepTypeAlwaysAbstain)
	require.NotNil(t, abstain)
	assert.Equal(t, "drep_always_abstain", *abstain)

	noConfidence := accountDrepID(nil, models.DrepTypeAlwaysNoConfidence)
	require.NotNil(t, noConfidence)
	assert.Equal(t, "drep_always_no_confidence", *noConfidence)

	assert.Nil(t, accountDrepID(nil, models.DrepTypeAddrKeyHash))
}
