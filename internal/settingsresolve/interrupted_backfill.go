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

package settingsresolve

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/blinklabs-io/dingo/database/dbinfo"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/internal/config"
	_ "modernc.org/sqlite" // the read opens the store without its provider
)

// ErrInterruptedBackfill is metadata.ErrInterruptedBackfill, which every
// provider's open also reports for such a store before it migrates the schema.
var ErrInterruptedBackfill = metadata.ErrInterruptedBackfill

// refuseInterruptedBackfill reports ErrInterruptedBackfill for a SQLite store
// in the data directory without changing its contents, so the refusal leaves
// the store as v0.94.2 wrote it. A store it cannot read, or one of another
// provider, is left for the provider's open, which refuses the same state
// before it changes the schema.
func refuseInterruptedBackfill(cfg *config.Config) error {
	switch cfg.Plugins.Storage.Metadata.Provider {
	case "", "sqlite":
	default:
		return nil
	}
	// Moving the settings into the dbinfo file is the first open of the
	// store by this release, which upgrades its schema: v0.94.2 then
	// refuses the store and no backfill can be finished there, so the store
	// is not read again.
	if info, err := dbinfo.Read(cfg.DatabasePath); err == nil &&
		info.HoldsGates() {
		return nil
	}
	path := filepath.Join(cfg.DatabasePath, "metadata.sqlite")
	if _, err := os.Stat(path); err != nil {
		return nil
	}
	raw, err := openLegacyStore(path)
	if err != nil {
		return nil
	}
	defer raw.Close()
	var status string
	if err := raw.QueryRow(
		`SELECT value FROM sync_state WHERE sync_key = 'sync_status'`,
	).Scan(&status); err != nil || status != "backfill" {
		return nil
	}
	// A store that left API mode keeps no API history to finish.
	var mode string
	if err := raw.QueryRow(
		`SELECT value FROM node_settings_gate WHERE name = 'storage_mode'`,
	).Scan(&mode); err != nil {
		mode = ""
	}
	if mode == "core" {
		return nil
	}
	return fmt.Errorf("%s: %w", path, ErrInterruptedBackfill)
}

// openLegacyStore opens the existing store at path for the one-off read. A
// connection that can write checkpoints and removes an uncheckpointed WAL on
// its close; a read-only one leaves it, so the provider's open that follows
// would rebuild the WAL-index and replay the same frames a second time. The
// checkpoint moves committed pages into the main file and changes no content.
// A store that cannot be opened for writing, such as one on a read-only
// volume, is read-only.
func openLegacyStore(path string) (*sql.DB, error) {
	for _, mode := range []string{"rw", "ro"} {
		raw, err := sql.Open("sqlite", "file:"+path+"?mode="+mode)
		if err != nil {
			continue
		}
		raw.SetMaxOpenConns(1)
		if err := raw.Ping(); err != nil {
			raw.Close()
			continue
		}
		return raw, nil
	}
	return nil, errors.New("legacy store cannot be opened")
}
