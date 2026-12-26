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

package metadata

import (
	"context"
	"time"
)

// DeferredIndexManager is an optional interface that metadata stores
// implement to participate in bulk-load index deferral. The Mithril
// sync orchestrator probes the store with a type assertion and skips
// deferral entirely when the store does not implement this
// interface.
//
// The manifest lives in
// github.com/blinklabs-io/dingo/database/plugin/metadata/deferred —
// kept in a sub-package so each plugin (sqlite, mysql, postgres) can
// import it without pulling in the parent metadata package, which
// side-effect-imports every plugin and would create an import
// cycle.
//
// Crash recovery contract:
//
//   - DropDeferredIndexes records the deferred.SyncStateKey marker
//     in sync_state BEFORE any DROP runs, so an interrupted run is
//     detectable on the next startup.
//   - BuildDeferredIndexes is idempotent: it skips indexes that
//     already exist and clears the sync_state marker only after
//     every manifest entry is present in the schema.
//   - HasDeferredIndexesPending answers the recovery question
//     without touching DDL, so callers like `dingo serve` can
//     decide whether to refuse startup or auto-repair.
type DeferredIndexManager interface {
	DropDeferredIndexes() error
	BuildDeferredIndexes() error
	HasDeferredIndexesPending() (bool, error)
}

// ContextDeferredIndexDropper is the cancellable form of the deferred-index
// drop used by bulk-load operations.
type ContextDeferredIndexDropper interface {
	DropDeferredIndexesContext(ctx context.Context) error
}

// RetainedIndexEnsurer is an optional companion to DeferredIndexManager for
// callers that resume an open deferred-index cycle. The cycle's DROP never
// ran on this binary, so a database whose cycle was opened by an older binary
// may lack indexes that binary dropped and this one keeps resident.
type RetainedIndexEnsurer interface {
	// EnsureRetainedIndexesContext creates every deferred.Retained index
	// missing from the schema and leaves present ones alone.
	EnsureRetainedIndexesContext(ctx context.Context) error
}

// MissingDeferredIndexLister lists missing entries in the complete deferred
// index manifest, for restore paths that rebuild the full manifest.
type MissingDeferredIndexLister interface {
	// MissingDeferredIndexes returns the names of the manifest entries
	// missing from the schema, in manifest order. It performs no DDL.
	MissingDeferredIndexes() ([]string, error)
}

// ContextMissingDeferredIndexLister is an optional companion to
// MissingDeferredIndexLister for cancellable operations such as restore.
type ContextMissingDeferredIndexLister interface {
	MissingDeferredIndexesContext(ctx context.Context) ([]string, error)
}

// ContextDeferredIndexBuilder is an optional companion to
// DeferredIndexManager for callers that own a cancellable context.
//
// BuildDeferredIndexes runs its DDL on a context the store creates, so a
// caller whose own context is cancelled still waits for the build to finish.
// Restore stages a full rebuild inside a cancellable operation and uses this
// instead; stores that do not implement it fall back to the uninterruptible
// call.
type ContextDeferredIndexBuilder interface {
	// BuildDeferredIndexesContext is BuildDeferredIndexes bound to ctx.
	BuildDeferredIndexesContext(ctx context.Context) error
}

// DeferredIndexProgressBuilder is an optional companion used by restore
// paths that need progress while a large index build is running.
type DeferredIndexProgressBuilder interface {
	// BuildDeferredIndexesContextWithProgress rebuilds missing full-manifest
	// indexes with ctx. before runs immediately before each DDL statement;
	// after runs after a successful build with its elapsed duration.
	BuildDeferredIndexesContextWithProgress(
		ctx context.Context,
		before func(string),
		after func(string, time.Duration),
	) error
}

// HashIndexDeferrer is the IndexerDB writer's control of deferred.HashIndexes.
// While they are dropped the store resolves replayed rows from an in-memory
// map of the live outputs, so only a single sequential replay writer may
// write identity rows.
type HashIndexDeferrer interface {
	// DropHashIndexesContext records the durable marker and drops the hash
	// indexes.
	DropHashIndexesContext(ctx context.Context) error
	// BuildHashIndexesContext rebuilds them as unique indexes and clears the
	// marker. It fails when the rows written without them repeat a hash.
	BuildHashIndexesContext(ctx context.Context) error
	// HashIndexesDeferred reports whether they are dropped, or may be after
	// a failed drop whose outcome could not be read back.
	HashIndexesDeferred() bool
	// HasAppliedTransactionsAfterSlot reports whether the store holds a
	// transaction applied after slot.
	HasAppliedTransactionsAfterSlot(
		ctx context.Context,
		slot uint64,
	) (bool, error)
}
