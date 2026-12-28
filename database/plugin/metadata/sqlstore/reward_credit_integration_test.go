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

func TestPostgresRewardCreditSetMatchesPerAccountPath(t *testing.T) {
	dsnA, schemaA := newPostgresIntegrationSchema(t)
	dsnB, schemaB := newPostgresIntegrationSchema(t)
	testRewardCreditSetMatchesPerAccountPath(
		t,
		newIntegrationSQLStore(t, "pgx", dsnA, "postgres", schemaA),
		newIntegrationSQLStore(t, "pgx", dsnB, "postgres", schemaB),
	)
}

func TestMySQLRewardCreditSetMatchesPerAccountPath(t *testing.T) {
	dsnA, dbA := newMySQLIntegrationDatabase(t)
	dsnB, dbB := newMySQLIntegrationDatabase(t)
	testRewardCreditSetMatchesPerAccountPath(
		t,
		newIntegrationSQLStore(t, "mysql", dsnA, "mysql", dbA),
		newIntegrationSQLStore(t, "mysql", dsnB, "mysql", dbB),
	)
}

func TestPostgresDelegatorListsIncludeUnfoldedRewardCredits(t *testing.T) {
	t.Parallel()
	dsn, schema := newPostgresIntegrationSchema(t)
	testDelegatorListsIncludeUnfoldedRewardCredits(
		t, newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLDelegatorListsIncludeUnfoldedRewardCredits(t *testing.T) {
	t.Parallel()
	dsn, database := newMySQLIntegrationDatabase(t)
	testDelegatorListsIncludeUnfoldedRewardCredits(
		t, newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}
