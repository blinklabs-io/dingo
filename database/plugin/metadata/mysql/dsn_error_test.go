//go:build dingo_extra_plugins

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

package mysql

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestOpenStoreParseErrorOmitsPassword covers DSNs the MySQL driver rejects
// with a message quoting part of them. The driver splits the database name
// at the last '/', so an unencoded '/' in a password with no database
// segment after it makes the rest of the password the database name, which
// it quotes when it cannot unescape it, and a parameter value it rejects.
// None of them parse, so no
// connection is attempted.
func TestOpenStoreParseErrorOmitsPassword(t *testing.T) {
	t.Parallel()

	const secret = "SENTINELMYSQLPASS"
	dsns := map[string]string{
		"slash in password": "dingo:pa/" + secret + "%zz@tcp(127.0.0.1:3306)",
		// The '?' after the '/' starts the parameters, and the driver
		// quotes a parameter value it rejects.
		"slash and question mark in password": "dingo:pa/x?parseTime=" +
			secret + "@tcp(127.0.0.1:3306)",
	}
	paths := map[string]func() (context.Context, metadata.ProviderDependencies){
		"configured": func() (context.Context, metadata.ProviderDependencies) {
			return context.Background(), metadata.ProviderDependencies{}
		},
		"core namespace": func() (context.Context, metadata.ProviderDependencies) {
			return context.Background(), metadata.ProviderDependencies{
				CoreNamespace: true,
			}
		},
		"indexer profile": func() (context.Context, metadata.ProviderDependencies) {
			return metadata.WithIndexerProfile(
				context.Background(),
				"utxo",
			), metadata.ProviderDependencies{}
		},
	}
	for dsnName, dsn := range dsns {
		for pathName, setup := range paths {
			t.Run(dsnName+"/"+pathName, func(t *testing.T) {
				t.Parallel()

				ctx, deps := setup()
				_, err := openStore(ctx, Config{DSN: dsn}, deps)
				require.Error(t, err)
				assert.NotContains(t, err.Error(), secret)
				assert.Contains(t, err.Error(), "parse MySQL DSN")
			})
		}
	}
}

// TestConnArgsParseErrorOmitsPassword covers the backup and restore path,
// which parses the DSN again.
func TestConnArgsParseErrorOmitsPassword(t *testing.T) {
	t.Parallel()

	const secret = "SENTINELMYSQLPASS"
	_, _, _, err := connArgs("dingo:pa/" + secret + "%zz@tcp(127.0.0.1:3306)")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)
}
