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

package migrations_test

import (
	"fmt"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
)

// registryPosition returns the 1-based position in the SQLite registry of the
// migration with the given name. Tests seed the migrations before it and run
// it by that position, so it is looked up by name: a migration merged ahead of
// it moves the position, and the name does not.
func registryPosition(name string) int {
	registry, err := migrations.SQLiteRegistry()
	if err != nil {
		panic(fmt.Sprintf("load the SQLite registry: %v", err))
	}
	for i := range registry {
		if registry[i].Name == name {
			return i + 1
		}
	}
	panic(fmt.Sprintf("migration %q is not in the SQLite registry", name))
}
