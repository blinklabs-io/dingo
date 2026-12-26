//go:build dingo_db_integration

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

import "testing"

func TestPostgresConsensusCopyCarriesAddressDictionary(t *testing.T) {
	sourceDSN, sourceSchema := newPostgresIntegrationSchema(t)
	destDSN, destSchema := newPostgresIntegrationSchema(t)
	source := newIntegrationSQLStore(
		t, "pgx", sourceDSN, "postgres", sourceSchema,
	)
	dest := newIntegrationSQLStore(t, "pgx", destDSN, "postgres", destSchema)
	testConsensusCopyCarriesAddressDictionary(t, source, dest)
}

func TestMySQLConsensusCopyCarriesAddressDictionary(t *testing.T) {
	sourceDSN, sourceName := newMySQLIntegrationDatabase(t)
	destDSN, destName := newMySQLIntegrationDatabase(t)
	source := newIntegrationSQLStore(t, "mysql", sourceDSN, "mysql", sourceName)
	dest := newIntegrationSQLStore(t, "mysql", destDSN, "mysql", destName)
	testConsensusCopyCarriesAddressDictionary(t, source, dest)
}
