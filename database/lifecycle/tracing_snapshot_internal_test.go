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

package lifecycle

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/internal/tracing"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type snapshotBoundaryRecorder struct {
	*tracetest.SpanRecorder
	atEnd func(sdktrace.ReadOnlySpan)
}

type closingSnapshotBackup struct {
	blob.BlobStore
}

func (s closingSnapshotBackup) Backup(
	ctx context.Context,
	dst io.Writer,
) error {
	if err := s.BlobStore.(blob.Backuper).Backup(ctx, dst); err != nil {
		return err
	}
	output, ok := dst.(*os.File)
	if !ok {
		return fmt.Errorf("expected a local snapshot file, got %T", dst)
	}
	return output.Close()
}

func (r *snapshotBoundaryRecorder) OnEnd(span sdktrace.ReadOnlySpan) {
	if span.Name() == "snapshot.local" {
		r.atEnd(span)
	}
	r.SpanRecorder.OnEnd(span)
}

func snapshotAttribute(
	t *testing.T,
	span sdktrace.ReadOnlySpan,
	key attribute.Key,
) attribute.Value {
	t.Helper()
	attrs := attribute.NewSet(span.Attributes()...)
	value, ok := attrs.Value(key)
	require.True(t, ok, "missing snapshot attribute %q", key)
	return value
}

func TestSnapshotNativeCompletion(t *testing.T) {
	// Not t.Parallel: replaces the tracer provider and tracing mode.
	previous := otel.GetTracerProvider()
	recorder := &snapshotBoundaryRecorder{
		SpanRecorder: tracetest.NewSpanRecorder(),
	}
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	tracing.Configure(tracing.Config{Complete: true})
	t.Cleanup(func() {
		tracing.Disable()
		otel.SetTracerProvider(previous)
		require.NoError(t, provider.Shutdown(context.Background()))
	})
	src := newLedgerInternalSnapshotSource(t)
	block := newRestoreInternalTestBlock()
	require.NoError(t, src.db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(
			block.Slot,
			block.Hash,
		), BlockNumber: block.Number,
	}, nil))
	var dir string
	var opts []ManifestOption
	var durabilityErrors []error
	recorder.atEnd = func(span sdktrace.ReadOnlySpan) {
		if snapshotAttribute(t, span, "snapshot.finalized").AsBool() {
			_, err := ReadManifest(dir, opts...)
			durabilityErrors = append(durabilityErrors, err)
		}
	}

	t.Run("durable local completion and no-op", func(t *testing.T) {
		dir = snapshotTestDir(t, "local")
		opts = src.opts
		manifest, err := src.snapshot(t.Context(), dir)
		require.NoError(t, err)
		require.Len(t, recorder.Started(), 1)
		require.Len(t, recorder.Ended(), 1)
		span := recorder.Ended()[0]
		require.Equal(t, "snapshot.local", span.Name())
		require.Equal(
			t,
			"completed",
			snapshotAttribute(t, span, "snapshot.outcome").AsString(),
		)
		require.True(
			t,
			snapshotAttribute(t, span, "snapshot.tip_known").AsBool(),
		)
		require.Equal(t, manifest.TipSlot, block.Slot)
		require.Equal(
			t,
			"10",
			snapshotAttribute(t, span, "snapshot.tip_slot").AsString(),
		)
		require.Equal(t, hex.EncodeToString(manifest.TipHash),
			snapshotAttribute(t, span, "snapshot.tip_hash").AsString())
		require.Equal(t, span.EndTime().Sub(span.StartTime()).Nanoseconds(),
			snapshotAttribute(t, span, "snapshot.duration_ns").AsInt64())
		require.Len(t, durabilityErrors, 1)
		require.NoError(t, durabilityErrors[0])
		_, err = src.snapshot(t.Context(), dir)
		require.Error(t, err)
		require.Len(t, recorder.Started(), 1)
		require.Len(t, recorder.Ended(), 1)
	})

	t.Run("cancellation is terminal", func(t *testing.T) {
		dir = snapshotTestDir(t, "cancelled")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := src.snapshot(ctx, dir)
		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, recorder.Ended(), 2)
		span := recorder.Ended()[1]
		require.Equal(
			t,
			"cancelled",
			snapshotAttribute(t, span, "snapshot.outcome").AsString(),
		)
		require.False(
			t,
			snapshotAttribute(t, span, "snapshot.finalized").AsBool(),
		)
		require.NoFileExists(t, filepath.Join(dir, ManifestFileName))
	})

	t.Run("durability failure is not completion", func(t *testing.T) {
		dir = snapshotTestDir(t, "sync-failure")
		store := src.db.Blob()
		src.db.SetBlobStore(closingSnapshotBackup{BlobStore: store})
		t.Cleanup(func() { src.db.SetBlobStore(store) })
		_, err := src.snapshot(t.Context(), dir)
		require.ErrorIs(t, err, os.ErrClosed)
		require.ErrorContains(t, err, "sync ")
		require.Len(t, recorder.Ended(), 3)
		span := recorder.Ended()[2]
		require.Equal(
			t,
			"failed",
			snapshotAttribute(t, span, "snapshot.outcome").AsString(),
		)
		require.False(
			t,
			snapshotAttribute(t, span, "snapshot.finalized").AsBool(),
		)
		require.NoFileExists(t, filepath.Join(dir, ManifestFileName))
	})

	for _, catalog := range []bool{false, true} {
		name := "cloud upload is outside local completion"
		if catalog {
			name = "cloud catalog reconciliation is outside local completion"
		}
		t.Run(name, func(t *testing.T) {
			parent := snapshotTestParent(t)
			dir = filepath.Join(parent, "snapshot")
			opts = append(
				[]ManifestOption{WithManifestKey(catalogTestTrustKey)},
				src.opts...)
			if catalog {
				require.NoError(t, EnsureSnapshotCatalogContext(t.Context(), parent, opts...))
				require.NoError(t, os.WriteFile(
					snapshotCatalogPath(
						parent,
					),
					[]byte("not a sqlite database"),
					0o600,
				))
			}
			injected := errors.New("cloud storage unavailable")
			var cloudStarted time.Time
			registry := NewDestinationRegistry()
			registry.Register(
				"unavailable",
				func(*url.URL) (CloudDestination, error) {
					cloudStarted = time.Now()
					return nil, injected
				},
			)
			before := len(recorder.Ended())
			_, err := SnapshotToCloud(t.Context(), registry, src.db, dir,
				TriggerManual, "test", "badger", "sqlite",
				"unavailable://bucket/snapshots", "", "", opts...)
			require.ErrorIs(t, err, injected)
			if catalog {
				require.ErrorIs(t, err, ErrSnapshotCatalogUpdate)
			}
			require.Len(t, recorder.Ended(), before+1)
			span := recorder.Ended()[before]
			require.True(
				t,
				snapshotAttribute(t, span, "snapshot.finalized").AsBool(),
			)
			require.Equal(
				t,
				"completed",
				snapshotAttribute(t, span, "snapshot.outcome").AsString(),
			)
			require.False(t, cloudStarted.IsZero())
			require.False(t, span.EndTime().After(cloudStarted))
			require.NoError(t, durabilityErrors[len(durabilityErrors)-1])
		})
	}

	t.Run("disabled", func(t *testing.T) {
		tracing.Disable()
		before := len(recorder.Ended())
		_, err := src.snapshot(t.Context(), snapshotTestDir(t, "disabled"))
		require.NoError(t, err)
		require.Len(t, recorder.Ended(), before)
	})
	require.Len(t, recorder.Started(), len(recorder.Ended()))
}
