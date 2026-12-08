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

package sqlstore

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDRepCollectionArgsExpiryOrder(t *testing.T) {
	values := []uint64{2, 3}
	require.Equal(t, []any{uint64(2), uint64(3), uint64(2), uint64(3)}, drepCollectionArgs(values, 0))
	require.Equal(
		t,
		[]any{uint64(5), uint64(2), uint64(3), uint64(5), uint64(2), uint64(3)},
		drepCollectionArgs(values, 5),
	)
}
