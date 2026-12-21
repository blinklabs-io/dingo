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

package rewards

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestValidatePoolDelegatorsKeepsErrorsWithoutSuccessAllocations(t *testing.T) {
	pool := genChunkedPool(rand.New(rand.NewSource(1)), 1, 1000)
	allocations := testing.AllocsPerRun(20, func() {
		if err := validatePoolDelegators(pool); err != nil {
			panic(err)
		}
	})
	if allocations > 20 {
		t.Fatalf("validating delegators allocated %.0f times, want at most 20", allocations)
	}

	invalid := pool
	invalid.Delegators = append([]Delegator(nil), pool.Delegators...)
	invalid.Delegators[0].Credential.Tag = 2
	invalidTagErr := fmt.Sprintf(
		"%s: pool %s delegator has invalid credential tag 2",
		ErrInvalidParameters,
		pool.ID.String(),
	)
	if err := validatePoolDelegators(invalid); err == nil || err.Error() != invalidTagErr {
		t.Fatalf("invalid tag error = %v, want %q", err, invalidTagErr)
	}

	duplicate := pool
	duplicate.Delegators = append([]Delegator(nil), pool.Delegators...)
	duplicate.Delegators[1].Credential = duplicate.Delegators[0].Credential
	duplicateErr := fmt.Sprintf(
		"%s: duplicate delegator %x in pool %s",
		ErrInvalidParameters,
		duplicate.Delegators[0].Credential.Hash,
		pool.ID.String(),
	)
	if err := validatePoolDelegators(duplicate); err == nil || err.Error() != duplicateErr {
		t.Fatalf("duplicate error = %v, want %q", err, duplicateErr)
	}
}
