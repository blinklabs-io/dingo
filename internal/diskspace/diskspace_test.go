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

package diskspace

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// A negative available block count, which a filesystem reports once usage
// passes the space kept for root, leaves nothing for other writers.
func TestBlockBytesNegativeIsFull(t *testing.T) {
	t.Parallel()
	free, err := blockBytes(int64(-5), uint64(4096))
	require.NoError(t, err)
	require.Zero(t, free)
	require.ErrorIs(
		t,
		Check(
			func(string) (uint64, error) { return blockBytes(int64(-5), uint64(4096)) },
			"/data",
			1,
		),
		ErrFull,
	)
}

func TestBlockBytes(t *testing.T) {
	t.Parallel()
	free, err := blockBytes(int64(3), uint64(4096))
	require.NoError(t, err)
	require.Equal(t, uint64(3*4096), free)
	free, err = blockBytes(int64(math.MaxInt64), uint64(math.MaxUint64))
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), free)
	_, err = blockBytes(int64(1), int64(0))
	require.Error(t, err)
}
