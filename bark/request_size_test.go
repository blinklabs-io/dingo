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

package bark

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"connectrpc.com/connect"
	archive "github.com/blinklabs-io/bark/proto/v1alpha1/archive"
	archiveconnect "github.com/blinklabs-io/bark/proto/v1alpha1/archive/archivev1alpha1connect"
	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/stretchr/testify/require"
)

// legitimateRequestBytes is the largest request the derivation of
// DefaultBarkMaxRequestBytes allows: a PublishBatch of 170 blocks of 92 KiB.
const legitimateRequestBytes = 170 * 92 << 10

// fetchBlockWithRefOfSize sends a FetchBlock request through a started
// server. The hash is not a hash, so a request the server reads in full is
// answered InvalidArgument by the handler, while one over the read limit is
// refused by Connect before the handler runs.
func fetchBlockWithRefOfSize(
	t *testing.T,
	maxRequestBytes int,
	size int,
) error {
	t.Helper()
	b, err := NewBark(BarkConfig{
		DB:              newTestDB(t),
		Host:            "127.0.0.1",
		MaxRequestBytes: maxRequestBytes,
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() { _ = b.Stop(context.Background()) })
	client := archiveconnect.NewArchiveServiceClient(
		http.DefaultClient, "http://"+b.Addr(),
	)
	_, err = client.FetchBlock(
		t.Context(),
		connect.NewRequest(&archive.FetchBlockRequest{
			Blocks: []*archive.BlockRef{
				{Hash: new(strings.Repeat("a", size))},
			},
		}),
	)
	return err
}

func requireReadByHandler(t *testing.T, err error) {
	t.Helper()
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err), err)
}

func requireRefusedByReadLimit(t *testing.T, err error) {
	t.Helper()
	require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err), err)
}

func TestDefaultRequestLimit(t *testing.T) {
	t.Parallel()
	limit := internalconfig.DefaultBarkMaxRequestBytes
	require.Greater(t, limit, legitimateRequestBytes)

	t.Run("legitimate request is read", func(t *testing.T) {
		t.Parallel()
		requireReadByHandler(
			t, fetchBlockWithRefOfSize(t, limit, legitimateRequestBytes),
		)
	})
	t.Run("oversized request is refused", func(t *testing.T) {
		t.Parallel()
		requireRefusedByReadLimit(
			t, fetchBlockWithRefOfSize(t, limit, limit+1),
		)
	})
}

func TestConfiguredRequestLimit(t *testing.T) {
	t.Parallel()
	const smaller = 4096
	larger := 2 * internalconfig.DefaultBarkMaxRequestBytes

	t.Run("smaller applies", func(t *testing.T) {
		t.Parallel()
		requireReadByHandler(t, fetchBlockWithRefOfSize(t, smaller, smaller/2))
		requireRefusedByReadLimit(
			t, fetchBlockWithRefOfSize(t, smaller, smaller+1),
		)
	})
	t.Run("larger applies", func(t *testing.T) {
		t.Parallel()
		requireReadByHandler(t, fetchBlockWithRefOfSize(
			t, larger, internalconfig.DefaultBarkMaxRequestBytes+1,
		))
	})
	t.Run("zero is unlimited", func(t *testing.T) {
		t.Parallel()
		requireReadByHandler(t, fetchBlockWithRefOfSize(
			t, 0, internalconfig.DefaultBarkMaxRequestBytes+1,
		))
	})
}

func TestNewBarkRejectsNegativeMaxRequestBytes(t *testing.T) {
	t.Parallel()

	_, err := NewBark(BarkConfig{
		DB: newSigningTestDB(t, archiveTestOptions{}), MaxRequestBytes: -1,
	})
	require.ErrorContains(t, err, "MaxRequestBytes")
}
