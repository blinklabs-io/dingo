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

package migrations

import (
	"fmt"
	"strings"
)

const datumIndexerProfile = "datum_index"

var datumProfileTables = []string{
	"node_settings",
	"node_settings_gate",
	"sync_state",
	"backfill_checkpoint",
	"datum",
}

// IndexerProfileRegistry returns the restricted schema for a partial
// IndexerDB. Profiles are explicit so adding a future profile cannot silently
// receive the datum schema.
func IndexerProfileRegistry(profile, dialect string) ([]Migration, error) {
	if profile != datumIndexerProfile {
		return nil, fmt.Errorf("unknown IndexerDB profile %q", profile)
	}
	full, err := registryForDialect(dialect)
	if err != nil {
		return nil, err
	}
	var sql SQL
	for _, migration := range full {
		if migration.Version != 1 && migration.Version != 52 {
			continue
		}
		selected := migration.SQL[dialect]
		for _, statement := range selected.Expand {
			if datumProfileStatement(statement) {
				sql.Expand = append(sql.Expand, statement)
			}
		}
		for _, statement := range selected.Contract {
			if datumProfileStatement(statement) {
				sql.Contract = append(sql.Contract, statement)
			}
		}
	}
	if len(sql.Expand) == 0 {
		return nil, fmt.Errorf(
			"build IndexerDB profile %q for unsupported dialect %q",
			profile,
			dialect,
		)
	}
	switch dialect {
	case "sqlite", "postgres":
		sql.Expand = append(sql.Expand, `INSERT INTO node_settings_gate
(name, value, recorded_epoch, recorded_slot)
VALUES ('alonzo_pparams_unit', 'word-v1', 0, 0)
ON CONFLICT (name) DO NOTHING`)
	case "mysql":
		sql.Expand = append(sql.Expand, `INSERT IGNORE INTO node_settings_gate
(name, value, recorded_epoch, recorded_slot)
VALUES ('alonzo_pparams_unit', 'word-v1', 0, 0)`)
	default:
		return nil, fmt.Errorf("unsupported metadata dialect %q", dialect)
	}
	name := "datum-index-profile-v1"
	return []Migration{{
		Version:          1,
		Name:             name,
		BackfillRevision: "none",
		SQL:              map[string]SQL{dialect: sql},
	}}, nil
}

func datumProfileStatement(statement string) bool {
	lower := strings.TrimSpace(strings.ToLower(statement))
	// The full schema drops this index in a later migration as redundant with
	// the unique index behind uni_datum_hash, so the profile never creates it.
	if strings.Contains(lower, "idx_datum_hash") {
		return false
	}
	for _, table := range datumProfileTables {
		for _, token := range []string{
			"`" + table + "`",
			`"` + table + `"`,
			table,
		} {
			if strings.HasPrefix(lower, "create table if not exists "+token+" ") ||
				strings.HasPrefix(lower, "alter table "+token+" ") ||
				strings.HasPrefix(lower, "update "+token+" ") ||
				strings.Contains(lower, " on "+token+"(") ||
				strings.Contains(lower, " on "+token+" (") {
				return true
			}
		}
	}
	return false
}
