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

package postgres

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestOpenProviderParseErrorOmitsPassword covers DSNs whose password
// pgconn's own ParseConfigError text, or the parser error it wraps, quotes. None of them
// parse, so no connection is attempted.
func TestOpenProviderParseErrorOmitsPassword(t *testing.T) {
	t.Parallel()

	const secret = "SENTINELPGPASS"
	dsns := map[string]string{
		"spaced assignment": "host=127.0.0.1 user=dingo password = " +
			secret + " sslmode=bogus",
		"spaced quoted assignment": "host=127.0.0.1 user=dingo password = '" +
			secret + "' sslmode=bogus",
		"unquoted space in password": "host=127.0.0.1 user=dingo password=x " +
			secret + " sslmode=disable",
		// pgconn finds no userinfo before the '/', so the rest of the
		// password is parsed, and quoted, as the database name.
		"slash in URL password": "postgres://dingo:pa/" + secret +
			"%zz@127.0.0.1/dingo",
		"URL parameter without separator": "postgres://dingo@127.0.0.1/dingo?" +
			secret,
	}
	paths := map[string]func() (context.Context, metadata.ProviderDependencies){
		"configured": func() (context.Context, metadata.ProviderDependencies) {
			return context.Background(), metadata.ProviderDependencies{
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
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
				_, inst, err := openProvider(ctx, Config{DSN: dsn}, deps)
				if err == nil {
					// The configured path opens lazily, so the DSN is
					// first parsed when the instance starts.
					err = inst.Start(ctx)
					_ = inst.Stop(ctx)
				}
				require.Error(t, err)
				assert.NotContains(t, err.Error(), secret)
				assert.Contains(t, err.Error(),
					"cannot parse `"+dsnPlaceholder+"`: ")
				var parseErr *pgconn.ParseConfigError
				assert.True(t, errors.As(err, &parseErr),
					"the pgconn error must stay reachable: %v", err)
			})
		}
	}
}

// TestCoreDSNURLErrorOmitsPassword covers a URL DSN that pgconn accepts and
// net/url rejects. The net/url error quotes the whole DSN.
func TestCoreDSNURLErrorOmitsPassword(t *testing.T) {
	t.Parallel()

	const secret = "SENTINELPGPASS"
	_, err := coreDSN(
		"postgres://dingo:pa["+secret+"@127.0.0.1/dingo",
		"core",
	)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)
	var urlErr *url.Error
	assert.True(t, errors.As(err, &urlErr),
		"the net/url error must stay reachable: %v", err)
}

// TestConnEnvParseErrorOmitsPassword covers the backup and restore path,
// which parses the DSN again.
func TestConnEnvParseErrorOmitsPassword(t *testing.T) {
	t.Parallel()

	const secret = "SENTINELPGPASS"
	for _, dsn := range []string{
		"host=127.0.0.1 user=dingo password = " + secret + " sslmode=bogus",
		"postgres://dingo:pa/" + secret + "%zz@127.0.0.1/dingo",
	} {
		_, _, err := connEnv(dsn)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), secret)
	}
}
