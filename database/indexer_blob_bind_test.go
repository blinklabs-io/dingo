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

package database

import (
	"testing"

	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// cborOffsetRecorder records the source last bound to it.
type cborOffsetRecorder struct {
	bound types.CborOffsetSource
}

func (r *cborOffsetRecorder) SetCborOffsets(source types.CborOffsetSource) {
	r.bound = source
}

// An IndexerDB write with no CBOR entries unbinds the previous write's, so
// its rows cannot be stored with another block's entries.
func TestBindCborOffsetsWithoutEntriesClearsTheBinding(t *testing.T) {
	t.Parallel()
	store := &indexerBlobStore{}
	writer := &cborOffsetRecorder{}
	bindCborOffsets(store, writer, &BlockIngestionResult{})
	require.NotNil(t, writer.bound)
	bindCborOffsets(store, writer, nil)
	require.Nil(t, writer.bound, "a write with no entries keeps a stale source")
}
