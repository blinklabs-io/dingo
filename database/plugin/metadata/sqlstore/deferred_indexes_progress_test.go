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
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	"github.com/stretchr/testify/require"
)

type indexBuildRecord struct {
	Msg      string `json:"msg"`
	Index    string `json:"index"`
	Table    string `json:"table"`
	Position int    `json:"position"`
	Total    int    `json:"total"`
}

func indexBuildRecords(t *testing.T, logs *bytes.Buffer) []indexBuildRecord {
	t.Helper()
	var records []indexBuildRecord
	decoder := json.NewDecoder(logs)
	for decoder.More() {
		var r indexBuildRecord
		require.NoError(t, decoder.Decode(&r))
		if r.Msg == "building index" || r.Msg == "built index" {
			records = append(records, r)
		}
	}
	return records
}

func wantIndexBuildRecords(indexes ...deferred.Index) []indexBuildRecord {
	var records []indexBuildRecord
	for i, index := range indexes {
		for _, msg := range []string{"building index", "built index"} {
			records = append(records, indexBuildRecord{
				Msg: msg, Index: index.Name, Table: index.Table,
				Position: i + 1, Total: len(indexes),
			})
		}
	}
	return records
}

func TestDeferredIndexRebuildReportsEachIndexBuild(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	missing := []deferred.Index{deferred.Manifest[0], deferred.Manifest[1]}
	for _, index := range missing {
		_, err := store.writeDB.ExecContext(
			t.Context(),
			store.dialect.DropIndexSQL(index.Name, index.Table),
		)
		require.NoError(t, err)
	}
	var logs bytes.Buffer
	store.logger = slog.New(slog.NewJSONHandler(&logs, nil))

	require.NoError(t, store.BuildDeferredIndexesContext(t.Context()))

	require.Equal(
		t, wantIndexBuildRecords(missing...), indexBuildRecords(t, &logs),
	)
}

func TestRetainedIndexRepairReportsTheIndexBuild(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	index := deferred.Retained[0]
	_, err := store.writeDB.ExecContext(
		t.Context(), store.dialect.DropIndexSQL(index.Name, index.Table),
	)
	require.NoError(t, err)
	var logs bytes.Buffer
	store.logger = slog.New(slog.NewJSONHandler(&logs, nil))

	require.NoError(t, store.EnsureRetainedIndexesContext(t.Context()))

	want := wantIndexBuildRecords(index)
	for i := range want {
		want[i].Total = len(deferred.Retained)
	}
	require.Equal(t, want, indexBuildRecords(t, &logs))
}
