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

package config

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

// configLeafFieldPaths returns the dotted Go field path of every exported
// leaf (non-struct) field reachable from Config, which is exactly the set
// configLogClasses has to classify.
func configLeafFieldPaths(t *testing.T) []string {
	t.Helper()

	var paths []string
	var walk func(rt reflect.Type, prefix string)
	walk = func(rt reflect.Type, prefix string) {
		for field := range rt.Fields() {
			if !field.IsExported() {
				continue
			}
			ft := field.Type
			for ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			path := prefix + field.Name
			if ft.Kind() == reflect.Struct {
				walk(ft, path+".")
				continue
			}
			paths = append(paths, path)
		}
	}
	walk(reflect.TypeFor[Config](), "")
	slices.Sort(paths)
	return paths
}

// TestConfigLogClassesCoverEveryConfigField is the fail-safe gate on the
// redacted representation. An unclassified field resolves to logSecret, so
// adding one cannot leak a secret -- but it would silently reduce a benign
// new field to ***redacted*** in every operator's debug log. Failing here
// forces an explicit classification decision instead.
func TestConfigLogClassesCoverEveryConfigField(t *testing.T) {
	t.Parallel()

	classes := configLogClasses()
	paths := configLeafFieldPaths(t)
	for _, path := range paths {
		if _, ok := classes[path]; !ok {
			t.Errorf(
				"Config field %s has no logClass: add it to one of "+
					"the logPlain/logSecret/logURI/logProviderConfig "+
					"field lists in redact.go",
				path,
			)
		}
	}
	// A stale entry means a field was renamed or removed and its
	// classification no longer applies to anything.
	for path := range classes {
		if !slices.Contains(paths, path) {
			t.Errorf(
				"redact.go classifies %s, which is not a Config field",
				path,
			)
		}
	}
}

// TestConfigLogClassesAreUnambiguous catches a field path listed under two
// different classes, where the effective class would depend on map
// iteration order.
func TestConfigLogClassesAreUnambiguous(t *testing.T) {
	t.Parallel()

	seen := make(map[string]int)
	for _, paths := range [][]string{
		logPlainConfigFields,
		logSecretConfigFields,
		logURIConfigFields,
		logURLOrPathConfigFields,
		logHTTPURLConfigFields,
		logOriginConfigFields,
		logHostOnlyConfigFields,
		logProviderConfigFields,
		logEventSourcesConfigFields,
	} {
		for _, path := range paths {
			seen[path]++
		}
	}
	for path, count := range seen {
		if count > 1 {
			t.Errorf("Config field %s is classified %d times", path, count)
		}
	}
}

// sentinelSecrets are the distinctive values planted in the configuration
// below. None of them may appear in a rendered log line.
var sentinelSecrets = []string{
	"SENTINEL-BACKUP-ARG",
	"SENTINEL-BACKUP-ENVIRONMENT",
	"SENTINEL-KOIOS-API-KEY",
	"SENTINEL-METRICS-AUTH-TOKEN",
	"SENTINEL-BARK-PASSWORD",
	"SENTINEL-BARK-HOST-PASSWORD",
	"SENTINEL-MITHRIL-KEY",
	"SENTINEL-S3-SECRET-KEY",
	"SENTINEL-TOKEN-REGISTRY-PASSWORD",
	"SENTINEL-TOKEN-REGISTRY-PATH",
	"SENTINEL-MANIFEST-PATH",
	"SENTINEL-TOKEN-REGISTRY-HEADER",
	"SENTINEL-IPFS-PASSWORD",
	"SENTINEL-PG-PASSWORD",
	"SENTINEL-DSN-PASSWORD",
	"SENTINEL-DSN-KEYWORD-PASSWORD",
	"SENTINEL-UNKNOWN-PROVIDER-KEY",
	"SENTINEL-NESTED-PROVIDER-SECRET",
	"SENTINEL-MEMPOOL-LIST-SECRET",
	"SENTINEL-ARTIFACT-STORE-PASSWORD",
	"SENTINEL-EVENT-SOURCE-PASSWORD",
	// An AWS access key ID is half of a credential pair, and
	// "accessKeyId" is exactly the spelling a left-anchored
	// access[-_]?key pattern cannot reach past the "Id" suffix.
	"AKIAEXAMPLE",
	"SENTINEL-SCALAR-AUTH-SECTION",
	"SENTINEL-HTTP-USERNAME-ONLY",
}

// sentinelSecretConfig plants a sentinel in every secret-bearing field and
// provider-map key, alongside non-secret values that must survive.
func sentinelSecretConfig() *Config {
	certPath := "/etc/dingo/api.crt"
	return &Config{
		Network:          "preview",
		MetricsAuthToken: "SENTINEL-METRICS-AUTH-TOKEN",
		DatabasePath:     "/var/lib/dingo",
		StorageMode:      "api",
		Logging:          LoggingConfig{Format: "json", Level: "debug"},
		API: APIConfig{
			TLS: apiconfig.TLSPolicy{CertFilePath: &certPath},
		},
		KoiosParity: KoiosParityConfig{
			Enabled: true,
			APIKey:  "SENTINEL-KOIOS-API-KEY",
		},
		BarkBaseUrl: "https://bark:SENTINEL-BARK-PASSWORD@bark.example/api",
		BarkEventSources: []BarkEventSource{{
			Name: "upstream-relay",
			URL: "https://relay:SENTINEL-EVENT-SOURCE-PASSWORD@" +
				"relay.example:9090",
			EventTypes: []string{"chain.update"},
		}},
		BarkBlockDownloadHosts: []string{
			"https://blocks:SENTINEL-BARK-HOST-PASSWORD@blocks.example",
			"https://plain.example",
		},
		Mithril: MithrilConfig{
			AggregatorURL: "https://aggregator.example/aggregator" +
				"?apiKey='prefix'SENTINEL-MITHRIL-KEY&network=preview",
			Server: MithrilServerConfig{
				PublicBaseURL: "https://SENTINEL-HTTP-USERNAME-ONLY" +
					"@public.example",
				ArtifactStore: "s3://producer:SENTINEL-ARTIFACT-STORE-PASSWORD" +
					"@snapshots.example/dingo?network=preview",
			},
		},
		TokenRegistry: TokenRegistryConfig{
			SourceURL: "https://reg:SENTINEL-TOKEN-REGISTRY-PASSWORD" +
				"@registry.example/SENTINEL-TOKEN-REGISTRY-PATH/registry.tar.gz" +
				"?apiKey='prefix'SENTINEL-TOKEN-REGISTRY-PASSWORD",
			ManifestURL: "https://registry.example/SENTINEL-MANIFEST-PATH" +
				"/manifest.json",
			HeaderSecrets: map[string]string{
				"Authorization": "Bearer SENTINEL-TOKEN-REGISTRY-HEADER",
			},
		},
		OffchainMetadata: OffchainMetadataConfig{
			IPFSGatewayURL: "https://ipfs:SENTINEL-IPFS-PASSWORD" +
				"@ipfs.example/ipfs/",
		},
		DatabaseLifecycle: DatabaseLifecycleConfig{
			SnapshotCloudDestination: "s3://snapshots/dingo" +
				"?accessKeyId=AKIAEXAMPLE" +
				"&secretKey=SENTINEL-S3-SECRET-KEY",
		},
		ShelleyVRFKey: "/etc/dingo/vrf.skey",
		Plugins: PluginsConfig{
			Storage: StoragePluginsConfig{
				Backup: hostplugin.Selection{
					Provider: "backupfixture",
					Config: map[string]any{
						"args": []any{"SENTINEL-BACKUP-ARG"},
						"env": map[string]any{
							"region": "SENTINEL-BACKUP-ENVIRONMENT",
						},
					},
				},
				Blob: hostplugin.Selection{
					Provider: "badger",
					Config:   map[string]any{"dataDir": "/var/lib/dingo/blob"},
				},
				Metadata: hostplugin.Selection{
					Provider: "postgres",
					Config: map[string]any{
						"host":     "db.example",
						"port":     5432,
						"user":     "dingo",
						"database": "dingo",
						"sslMode":  "require",
						"password": "SENTINEL-PG-PASSWORD",
						"dsn": "host=db.example port=5432 dbname=dingo " +
							"password='SENTINEL-DSN-PASSWORD?part' " +
							"sslmode=require",
						"futureKey": "SENTINEL-UNKNOWN-PROVIDER-KEY",
					},
				},
			},
			Mempool: hostplugin.Selection{
				Provider: "dag",
				Config: map[string]any{
					"capacity": 1024,
					"futureList": []any{
						"SENTINEL-MEMPOOL-LIST-SECRET",
					},
				},
			},
			API: APIPluginsConfig{
				Blockfrost: hostplugin.Selection{
					Provider: "blockfrost",
					Config: map[string]any{
						"port": 3000,
						"futureSection": map[string]any{
							"deeper": map[string]any{
								"anything": "SENTINEL-NESTED-" +
									"PROVIDER-SECRET",
							},
						},
					},
				},
				Utxorpc: hostplugin.Selection{
					Provider: "utxorpc",
					Config: map[string]any{
						"port": 9090,
						// A scalar under a container key is not a
						// policy this walk can classify key by key.
						"auth": "SENTINEL-SCALAR-AUTH-SECTION",
					},
				},
				Mesh: hostplugin.Selection{
					Provider: "mesh",
					Config: map[string]any{
						"dsn": "mysql://mesh:" +
							"SENTINEL-DSN-KEYWORD-PASSWORD@tcp" +
							"(mesh.example:3306)/mesh",
					},
				},
			},
		},
	}
}

// TestConfigLogValueRedactsSentinelSecrets renders the configuration
// through both real slog handlers and asserts that no sentinel secret
// survives, and that non-secret values still do.
func TestConfigLogValueRedactsSentinelSecrets(t *testing.T) {
	t.Parallel()

	cfg := sentinelSecretConfig()
	handlers := map[string]func(*bytes.Buffer) slog.Handler{
		"text": func(b *bytes.Buffer) slog.Handler {
			return slog.NewTextHandler(b, nil)
		},
		"json": func(b *bytes.Buffer) slog.Handler {
			return slog.NewJSONHandler(b, nil)
		},
	}
	for name, newHandler := range handlers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer
			slog.New(newHandler(&buf)).Info("config", "config", cfg)
			rendered := buf.String()
			for _, sentinel := range sentinelSecrets {
				if strings.Contains(rendered, sentinel) {
					t.Errorf("rendered log leaks %s", sentinel)
				}
			}
			// Negative case: redaction must not blank the record.
			for _, want := range []string{
				"preview",
				"/var/lib/dingo",
				"/etc/dingo/api.crt",
				"/etc/dingo/vrf.skey",
				"badger",
				"backupfixture",
				"postgres",
				"db.example",
				"5432",
				"dingo",
				"require",
				"aggregator.example",
				"snapshots.example",
				"registry.example",
				"blocks.example",
				"plain.example",
				"snapshots/dingo",
				"mesh.example:3306",
				"1024",
				"upstream-relay",
				"relay.example:9090",
				"chain.update",
			} {
				if !strings.Contains(rendered, want) {
					t.Errorf(
						"rendered log dropped non-secret %q:\n%s",
						want,
						rendered,
					)
				}
			}
			if !strings.Contains(rendered, redactedPlaceholder) {
				t.Errorf("rendered log has no redaction marker:\n%s",
					rendered)
			}
		})
	}
}

// TestRedactURLToHost pins the host-only rendering of a mirror URL: the path
// is dropped with the credentials, and a value with no safe parsed form is
// replaced rather than echoed.
func TestRedactURLToHost(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"plain", "https://registry.example/reg.tar.gz", "https://registry.example"},
		{"no path", "https://registry.example", "https://registry.example"},
		{"port", "https://registry.example:8443/a/b", "https://registry.example:8443"},
		{"http", "http://registry.example/a", "http://registry.example"},
		{"uppercase scheme", "HTTPS://registry.example/a", "https://registry.example"},
		{"capability path", "https://registry.example/SENTINEL-PATH/x", "https://registry.example"},
		{"userinfo query fragment", "https://u:p@registry.example/SENTINEL-PATH?k=SENTINEL-Q#SENTINEL-F", "https://registry.example"},
		{"surrounding space", "  https://registry.example/SENTINEL-PATH ", "https://registry.example"},
		{"malformed escape", "https://registry.example/%zz", redactedPlaceholder},
		{"opaque", "https:registry.example/SENTINEL-PATH", redactedPlaceholder},
		{"no host", "https:///SENTINEL-PATH", redactedPlaceholder},
		{"not http", "ftp://registry.example/SENTINEL-PATH", redactedPlaceholder},
		{"relative", "/SENTINEL-PATH/registry.tar.gz", redactedPlaceholder},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := redactURLToHost(tc.in)
			if got != tc.want {
				t.Errorf("redactURLToHost(%q) = %q, want %q", tc.in, got, tc.want)
			}
			if strings.Contains(got, "SENTINEL") {
				t.Errorf("redactURLToHost(%q) leaks: %q", tc.in, got)
			}
		})
	}
}

func TestRedactURICredentials(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "empty",
			in:   "",
			want: "",
		},
		{
			name: "postgres url keeps host database and sslmode",
			in: "postgres://dingo:hunter2@db.example:5432/dingo" +
				"?sslmode=require",
			want: "postgres://dingo:" + redactedPlaceholder +
				"@db.example:5432/dingo?sslmode=require",
		},
		{
			name: "mysql dsn without scheme",
			in:   "dingo:hunter2@tcp(db.example:3306)/dingo",
			want: "dingo:" + redactedPlaceholder +
				"@tcp(db.example:3306)/dingo",
		},
		{
			name: "keyword form dsn",
			in:   "host=db.example user=dingo password=hunter2 dbname=dingo",
			want: "host=db.example user=dingo password=" +
				redactedPlaceholder + " dbname=dingo",
		},
		{
			name: "keyword dsn question mark in password",
			in:   "host=db.example password='secret?part' dbname=dingo",
			want: "host=db.example password=" + redactedPlaceholder +
				" dbname=dingo",
		},
		{
			name: "keyword dsn leading whitespace and query-shaped password",
			in:   "  password = 'prefix?apiKey=secret' dbname=dingo",
			want: "  password = " + redactedPlaceholder + " dbname=dingo",
		},
		{
			name: "relative query retains credential boundary",
			in:   "path?apiKey=secret&page=2",
			want: "path?apiKey=" + redactedPlaceholder + "&page=2",
		},
		{
			name: "ambiguous unquoted dsn keeps query-shaped suffix secret",
			in:   "password=secret?network=preview&apiKey=key",
			want: "password=" + redactedPlaceholder,
		},
		{
			name: "unquoted dsn retains whitespace-delimited database",
			in:   "password=secret?network=preview dbname=dingo",
			want: "password=" + redactedPlaceholder + " dbname=dingo",
		},
		{
			name: "ambiguous relative query still redacts credentials",
			in:   "path=value?apiKey=secret&page=2",
			want: "path=value?apiKey=" + redactedPlaceholder + "&page=2",
		},
		{
			name: "mysql query and userinfo",
			in:   "dingo:secret@tcp(db.example:3306)/db?apiKey=key&parseTime=true",
			want: "dingo:" + redactedPlaceholder +
				"@tcp(db.example:3306)/db?apiKey=" +
				redactedPlaceholder + "&parseTime=true",
		},
		{
			name: "credential query parameter",
			in:   "https://aggregator.example/x?apiKey=abc123&network=preview",
			want: "https://aggregator.example/x?apiKey=" +
				redactedPlaceholder + "&network=preview",
		},
		{
			name: "query quotes are literal",
			in:   "https://api.example/v1?apiKey='prefix'credential&page=2",
			want: "https://api.example/v1?apiKey=" +
				redactedPlaceholder + "&page=2",
		},
		{
			name: "query quotes do not hide following parameter",
			in:   "https://api.example/v1?apiKey='credential&page=2",
			want: "https://api.example/v1?apiKey=" +
				redactedPlaceholder + "&page=2",
		},
		{
			name: "quoted keyword dsn password containing whitespace",
			in: "host=db.example password='hunter 2 three' " +
				"dbname=dingo",
			want: "host=db.example password=" + redactedPlaceholder +
				" dbname=dingo",
		},
		{
			name: "double quoted keyword dsn password",
			in:   `host=db.example password="hunter 2" dbname=dingo`,
			want: "host=db.example password=" + redactedPlaceholder +
				" dbname=dingo",
		},
		{
			name: "keyword dsn with whitespace around equals",
			in:   "host=db.example password = hunter2 dbname=dingo",
			want: "host=db.example password = " +
				redactedPlaceholder + " dbname=dingo",
		},
		{
			name: "empty keyword value does not consume the next pair",
			in:   "password= dbname=dingo",
			want: "password= dbname=dingo",
		},
		{
			name: "prefixed credential query parameters",
			in: "https://idp.example/token?client_secret=hunter2" +
				"&api_token=abc123&network=preview",
			want: "https://idp.example/token?client_secret=" +
				redactedPlaceholder + "&api_token=" +
				redactedPlaceholder + "&network=preview",
		},
		{
			name: "suffixed credential query parameter",
			in: "s3://snapshots/dingo?accessKeyId=AKIAEXAMPLE" +
				"&secretKey=hunter2&prefix=dingo",
			want: "s3://snapshots/dingo?accessKeyId=" +
				redactedPlaceholder + "&secretKey=" +
				redactedPlaceholder + "&prefix=dingo",
		},
		{
			name: "percent encoded credential parameter name",
			in: "https://api.example/v1?api%5Fkey=abc123" +
				"&page%5Fsize=50",
			want: "https://api.example/v1?api%5Fkey=" +
				redactedPlaceholder + "&page%5Fsize=50",
		},
		{
			name: "plus encoded credential parameter name",
			in:   "https://api.example/v1?api+key=abc123&page=2",
			want: "https://api.example/v1?api+key=" +
				redactedPlaceholder + "&page=2",
		},
		{
			name: "undecodable parameter name fails closed",
			in:   "https://api.example/v1?api%5key=abc123&page=2",
			want: "https://api.example/v1?api%5key=" +
				redactedPlaceholder + "&page=2",
		},
		{
			name: "keyword dsn password with an escape in it",
			in:   "host=db.example password=hunter%202 dbname=dingo",
			want: "host=db.example password=" + redactedPlaceholder +
				" dbname=dingo",
		},
		{
			name: "kebab case credential header parameter",
			in:   "https://api.example/v1?x-api-key=abc123&page=2",
			want: "https://api.example/v1?x-api-key=" +
				redactedPlaceholder + "&page=2",
		},
		{
			name: "semicolon separated query parameters",
			in:   "https://api.example/v1?apiToken=abc123;page=2",
			want: "https://api.example/v1?apiToken=" +
				redactedPlaceholder + ";page=2",
		},
		{
			name: "a parameter naming a file is a path not a credential",
			in:   "https://api.example/v1?tokenFilePath=/etc/dingo/t",
			want: "https://api.example/v1?tokenFilePath=/etc/dingo/t",
		},
		{
			name: "credential fragment is redacted",
			in:   "https://api.example/v1?page=2#apiKey=abc123",
			want: "https://api.example/v1?page=2#apiKey=" +
				redactedPlaceholder,
		},
		{
			name: "no credentials is unchanged",
			in:   "https://aggregator.example/aggregator",
			want: "https://aggregator.example/aggregator",
		},
		{
			// A database username is an identifier worth logging. HTTP(S)
			// URL fields strip the whole userinfo instead, see
			// TestConfigLogValueOmitsUsernameOnlyURLCredentials.
			name: "database username without password is kept",
			in:   "postgres://dingo@db.example/dingo",
			want: "postgres://dingo@db.example/dingo",
		},
		{
			name: "ipv6 host without userinfo is unchanged",
			in:   "http://[::1]:3000/metrics",
			want: "http://[::1]:3000/metrics",
		},
		{
			name: "bucket uri is unchanged",
			in:   "s3://snapshots/dingo",
			want: "s3://snapshots/dingo",
		},
		{
			name: "at sign in path is not userinfo",
			in:   "https://registry.example/a@b/registry.tar.gz",
			want: "https://registry.example/a@b/registry.tar.gz",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := redactURICredentials(tc.in); got != tc.want {
				t.Errorf(
					"redactURICredentials(%q) = %q, want %q",
					tc.in,
					got,
					tc.want,
				)
			}
		})
	}
}

func TestRedactKeywordDSNMatchesPgxValueBoundary(t *testing.T) {
	const dsn = "host=localhost user=dingo dbname=dingo sslmode=disable " +
		"connect_timeout=5 password=secret?network=preview&apiKey=key"

	for _, name := range []string{
		"PGSERVICE", "PGSERVICEFILE", "PGPASSFILE", "PGTARGETSESSIONATTRS",
		"PGSSLMODE", "PGHOST", "PGPORT", "PGUSER", "PGDATABASE", "PGOPTIONS",
		"PGCONNECT_TIMEOUT",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("PGSERVICEFILE", os.DevNull)
	t.Setenv("PGPASSFILE", os.DevNull)
	parsed, err := pgconn.ParseConfig(dsn)
	require.NoError(t, err)
	require.Equal(t, "secret?network=preview&apiKey=key", parsed.Password)
	require.Equal(
		t,
		"host=localhost user=dingo dbname=dingo sslmode=disable "+
			"connect_timeout=5 password="+redactedPlaceholder,
		redactURICredentials(dsn),
	)
	require.Equal(
		t,
		"path=value?network=preview&apiKey="+redactedPlaceholder,
		redactURICredentials("path=value?network=preview&apiKey=key"),
	)
}

// TestProviderConfigUnknownKeyIsRedacted pins the fail-safe default for a
// provider configuration map: a key nobody has classified is redacted, at
// any nesting depth, rather than logged on the chance that it is benign.
func TestProviderConfigUnknownKeyIsRedacted(t *testing.T) {
	t.Parallel()

	value := providerConfigValue(reflect.ValueOf(map[string]any{
		"host":       "db.example",
		"futureKey":  "unclassified-secret",
		"futureTree": map[string]any{"deeper": "unclassified-nested-secret"},
	}))
	rendered := value.String()
	for _, unwanted := range []string{
		"unclassified-secret",
		"unclassified-nested-secret",
	} {
		if strings.Contains(rendered, unwanted) {
			t.Errorf("provider config leaks %q: %s", unwanted, rendered)
		}
	}
	if !strings.Contains(rendered, "db.example") {
		t.Errorf("provider config dropped classified host: %s", rendered)
	}
}

// TestProviderConfigRendersImmutableArchiveCache pins that the ImmutableDB
// archive cache size, which holds no secret, reaches startup logs.
func TestProviderConfigRendersImmutableArchiveCache(t *testing.T) {
	t.Parallel()

	rendered := providerConfigValue(
		reflect.ValueOf(map[string]any{"archiveCacheMb": 64}),
	).String()
	if !strings.Contains(rendered, "64") {
		t.Errorf("provider config hides archiveCacheMb: %s", rendered)
	}
}

// credentialKeyNameSpellings is the table that stops the next round of
// missed spellings. Every entry is one way an operator, a provider, or a
// cloud SDK spells the same handful of credential terms; the classifier
// has to reach the same verdict for all of them, and a reviewer can read
// the term set in redact.go directly against this list.
var credentialKeyNameSpellings = map[string]bool{
	// camelCase
	"apiKey":          true,
	"apiToken":        true,
	"accessKeyId":     true,
	"secretAccessKey": true,
	"authToken":       true,
	"refreshToken":    true,
	"sessionToken":    true,
	"privateKey":      true,
	"clientSecret":    true,
	"sasToken":        true,
	"accountKey":      true,
	"signingKey":      true,
	"subscriptionKey": true,
	// snake_case
	"api_key":               true,
	"api_token":             true,
	"client_secret":         true,
	"access_key_id":         true,
	"aws_secret_access_key": true,
	"auth_token":            true,
	// SCREAMING_SNAKE_CASE
	"API_KEY":               true,
	"CLIENT_SECRET":         true,
	"AWS_SECRET_ACCESS_KEY": true,
	// kebab-case
	"api-key":       true,
	"x-api-key":     true,
	"client-secret": true,
	"access-key-id": true,
	// dotted
	"auth.token": true,
	// PascalCase and acronym runs
	"SharedAccessSignature": true,
	"APIKey":                true,
	"SASToken":              true,
	// run together, no separator at all
	"apikey":       true,
	"apitoken":     true,
	"accesskeyid":  true,
	"clientsecret": true,
	// percent- and plus-encoded, the spellings a URI query carries a
	// parameter name in. The classifier decodes a name before it splits
	// it, so an encoding cannot move a term out of reach.
	"api%5Fkey":       true,
	"api%5fkey":       true,
	"api+key":         true,
	"client%2Dsecret": true,
	"page%5Fsize":     false,
	// An escape that does not decode leaves the name unreadable, here
	// and in whatever would consume it, so it is treated as a
	// credential rather than rendered.
	"api%5key": true,
	"100%pure": true,
	// bare terms
	"password":  true,
	"passwd":    true,
	"pwd":       true,
	"secret":    true,
	"token":     true,
	"sig":       true,
	"signature": true,
	// prefixed and suffixed around the credential term
	"dingoApiToken": true,
	"apiKeyValue":   true,
	// A key naming a location holds a path, which an operator needs.
	"tokenFilePath":  false,
	"tokenFile":      false,
	"secretFile":     false,
	"passwordFile":   false,
	"signingKeyFile": false,
	"keyFilePath":    false,
	"certFilePath":   false,
	"dataDir":        false,
	// A key word with no credential qualifier is not a credential.
	"publicKeys":    false,
	"shelleyVrfKey": false,
	"keyName":       false,
	// Benign names that embed a credential term as a substring must not
	// classify on it.
	"monkey":      false,
	"keyspace":    false,
	"passthrough": false,
	"bypass":      false,
	// Real provider keys that carry no secret.
	"host":             false,
	"port":             false,
	"user":             false,
	"database":         false,
	"sslMode":          false,
	"timeZone":         false,
	"dsn":              false,
	"endpoint":         false,
	"url":              false,
	"bucket":           false,
	"region":           false,
	"prefix":           false,
	"timeout":          false,
	"mode":             false,
	"maxConnections":   false,
	"poolMaxOpenConns": false,
	"capacity":         false,
	"network":          false,
	"":                 false,
}

// TestIsCredentialKeyName runs the credential classifier over every
// spelling in credentialKeyNameSpellings.
func TestIsCredentialKeyName(t *testing.T) {
	t.Parallel()

	for name, want := range credentialKeyNameSpellings {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if got := isCredentialKeyName(name); got != want {
				t.Errorf(
					"isCredentialKeyName(%q) = %t, want %t (words %q)",
					name,
					got,
					want,
					keyNameWords(name),
				)
			}
		})
	}
}

// TestKeyNameWords pins the decomposition the classifier decides on, so a
// failing classification can be read as either a wrong split or a wrong
// term set rather than one opaque verdict.
func TestKeyNameWords(t *testing.T) {
	t.Parallel()

	tests := map[string][]string{
		"accessKeyId":           {"access", "key", "id"},
		"access_key_id":         {"access", "key", "id"},
		"ACCESS-KEY-ID":         {"access", "key", "id"},
		"accesskeyid":           {"access", "key", "id"},
		"APIKey":                {"api", "key"},
		"IPFSGatewayURL":        {"ipfs", "gateway", "url"},
		"SharedAccessSignature": {"shared", "access", "signature"},
		"sha256Key":             {"sha256", "key"},
		"client_secret":         {"client", "secret"},
		"auth.token":            {"auth", "token"},
		// No vocabulary segmentation covers these, so they stay whole
		// instead of matching on an embedded term.
		"monkey":   {"monkey"},
		"keyspace": {"keyspace"},
		"sslmode":  {"sslmode"},
		"datadir":  {"datadir"},
	}
	for name, want := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if got := keyNameWords(name); !slices.Equal(got, want) {
				t.Errorf("keyNameWords(%q) = %q, want %q", name, got, want)
			}
		})
	}
}

// TestProviderConfigKeyTableAgreesWithClassifier holds the hand-written
// provider key table and the credential classifier to one answer.
// providerConfigKeyClass consults the classifier first, so a key listed
// plain or URI that the classifier reads as a credential would be
// silently over-redacted at runtime, and a key listed secret that the
// classifier reads as benign would mean the term set has a hole.
func TestProviderConfigKeyTableAgreesWithClassifier(t *testing.T) {
	t.Parallel()

	for _, key := range slices.Concat(
		providerConfigPlainKeys,
		providerConfigSectionKeys,
		providerConfigURIKeys,
	) {
		if isCredentialKeyName(key) {
			t.Errorf(
				"provider key %q is classified renderable but reads as "+
					"a credential (words %q)",
				key,
				keyNameWords(key),
			)
		}
	}
	for _, key := range providerConfigSecretKeys {
		if !isCredentialKeyName(key) {
			t.Errorf(
				"provider key %q is classified secret but does not read "+
					"as a credential (words %q)",
				key,
				keyNameWords(key),
			)
		}
	}
}

// credentialShapedPlainConfigFields are the Config field paths that read
// as credential-shaped but are deliberately rendered. Both name an
// on-chain Midnight policy ID or asset name for an authorization token --
// public ledger data, not the token. The Config field paths are
// exhaustively enumerated and gated by
// TestConfigLogClassesCoverEveryConfigField, so that path keeps its
// explicit human decision instead of deferring to a name-shape heuristic;
// this list is what makes each such decision reviewable.
var credentialShapedPlainConfigFields = []string{
	"Midnight.AuthTokenAssetName",
	"Midnight.AuthTokenPolicyID",
}

// TestConfigFieldClassesAgreeWithClassifier runs the credential
// classifier over the leaf name of every classified Config field path. A
// new secret-bearing field whose name reads as a credential but that was
// classified plain fails here, which is the audit the provider-key path
// gets at runtime.
func TestConfigFieldClassesAgreeWithClassifier(t *testing.T) {
	t.Parallel()

	var exercised []string
	for _, path := range slices.Concat(
		logPlainConfigFields,
		logURIConfigFields,
		logURLOrPathConfigFields,
		logHTTPURLConfigFields,
		logOriginConfigFields,
		logHostOnlyConfigFields,
		logProviderConfigFields,
	) {
		leaf := path
		if i := strings.LastIndex(path, "."); i >= 0 {
			leaf = path[i+1:]
		}
		if !isCredentialKeyName(leaf) {
			continue
		}
		if slices.Contains(credentialShapedPlainConfigFields, path) {
			exercised = append(exercised, path)
			continue
		}
		t.Errorf(
			"Config field %s is classified renderable but its name "+
				"reads as a credential (words %q): classify it as a "+
				"secret, or add it to "+
				"credentialShapedPlainConfigFields with a reason",
			path,
			keyNameWords(leaf),
		)
	}
	for _, path := range credentialShapedPlainConfigFields {
		if !slices.Contains(exercised, path) {
			t.Errorf(
				"credentialShapedPlainConfigFields lists %s, which is "+
					"no longer a credential-shaped renderable field",
				path,
			)
		}
	}
	for _, path := range logSecretConfigFields {
		leaf := path
		if i := strings.LastIndex(path, "."); i >= 0 {
			leaf = path[i+1:]
		}
		if !isCredentialKeyName(leaf) {
			t.Errorf(
				"Config field %s is classified secret but its name does "+
					"not read as a credential (words %q)",
				path,
				keyNameWords(leaf),
			)
		}
	}
}

func TestImmutableDbPathRedactsRemoteCredentialsAndPreservesLocalPath(
	t *testing.T,
) {
	t.Parallel()

	cfg := Config{ImmutableDbPath: "https://credential-name:password@example.test/db?" +
		"apiKey=query-secret#access_token=fragment-secret"}
	rendered := fmt.Sprint(cfg.LogValue())
	for _, secret := range []string{
		"credential-name", "password", "query-secret", "fragment-secret",
	} {
		if strings.Contains(rendered, secret) {
			t.Errorf("ImmutableDbPath leaks %q: %s", secret, rendered)
		}
	}
	if !strings.Contains(rendered, "example.test/db") {
		t.Errorf("ImmutableDbPath dropped the remote host and path: %s", rendered)
	}

	cfg.ImmutableDbPath = "/var/lib/dingo/password=ordinary-path"
	rendered = fmt.Sprint(cfg.LogValue())
	if !strings.Contains(rendered, cfg.ImmutableDbPath) {
		t.Errorf("ImmutableDbPath changed a local path: %s", rendered)
	}

	cfg.ImmutableDbPath = "https://credential-name:pass%zz@example.test/db"
	rendered = fmt.Sprint(cfg.LogValue())
	for _, secret := range []string{"credential-name", "pass%zz"} {
		if strings.Contains(rendered, secret) {
			t.Errorf("malformed ImmutableDbPath leaks %q: %s", secret, rendered)
		}
	}
	if !strings.Contains(rendered, "example.test/db") {
		t.Errorf("malformed ImmutableDbPath dropped the remote host and path: %s", rendered)
	}

	for _, path := range []string{
		" https://credential-name:password@example.test/db",
		"\u00a0https://credential-name:password@example.test/db",
		"https:///db?apiKey=query-secret",
	} {
		cfg.ImmutableDbPath = path
		rendered = fmt.Sprint(cfg.LogValue())
		for _, secret := range []string{
			"credential-name", "password", "query-secret",
		} {
			if strings.Contains(rendered, secret) {
				t.Errorf("ImmutableDbPath %q leaks %q: %s", path, secret, rendered)
			}
		}
	}
}

// TestProviderConfigSecretSubtreeIsRedactedWhole pins that a
// secret-classified or unclassified provider key covers everything under
// it. Recursing into the subtree would reclassify its inner keys by their
// own names, and an inner key that happens to be classified plain --
// "host", "mode" -- would then render part of a secret-bearing value.
func TestProviderConfigSecretSubtreeIsRedactedWhole(t *testing.T) {
	t.Parallel()

	value := providerConfigValue(reflect.ValueOf(map[string]any{
		"host": "db.example",
		"token": map[string]any{
			"host": "nested-under-secret-key",
			"mode": "nested-under-secret-key-mode",
		},
		"clientSecret": map[string]any{
			"mode": "nested-under-credential-shaped-key",
		},
		"futureTree": map[string]any{
			"host": "nested-under-unclassified-key",
		},
	}))
	rendered := value.String()
	for _, unwanted := range []string{
		"nested-under-secret-key",
		"nested-under-secret-key-mode",
		"nested-under-credential-shaped-key",
		"nested-under-unclassified-key",
	} {
		if strings.Contains(rendered, unwanted) {
			t.Errorf("provider config leaks %q: %s", unwanted, rendered)
		}
	}
	if !strings.Contains(rendered, "db.example") {
		t.Errorf("provider config dropped classified host: %s", rendered)
	}
}

// TestProviderConfigKeyClassesAreUnambiguous catches a provider key listed
// under two classes, where the effective class would depend on map
// iteration order.
func TestProviderConfigKeyClassesAreUnambiguous(t *testing.T) {
	t.Parallel()

	seen := make(map[string]int)
	for _, keys := range [][]string{
		providerConfigPlainKeys,
		providerConfigSectionKeys,
		providerConfigURIKeys,
		providerConfigSecretKeys,
	} {
		for _, key := range keys {
			seen[key]++
		}
	}
	for key, count := range seen {
		if count > 1 {
			t.Errorf("provider key %q is classified %d times", key, count)
		}
	}
}

// TestProviderConfigSectionKeyRequiresASection is the value-shape
// counterpart to classifying "tls" as a container. That key
// names a nested section, so a section is walked and classified key by key
// while a value of any other shape at the same key is not a policy this
// walk can classify at all and is redacted whole. Classifying it
// renderable instead rendered a scalar there as plain text.
func TestProviderConfigSectionKeyRequiresASection(t *testing.T) {
	t.Parallel()

	shapes := map[string]any{
		"scalar": "SENTINEL-SECTION-SCALAR",
		"slice":  []any{"SENTINEL-SECTION-SLICE"},
		"sliceOfMaps": []any{
			map[string]any{"mode": "SENTINEL-SECTION-SLICE-MAP"},
		},
		"nonStringKeyedMap": map[int]any{
			1: "SENTINEL-SECTION-INT-MAP",
		},
	}
	for _, key := range providerConfigSectionKeys {
		for shape, value := range shapes {
			t.Run(key+"/"+shape, func(t *testing.T) {
				t.Parallel()

				rendered := providerConfigValue(reflect.ValueOf(
					map[string]any{key: value},
				)).String()
				if strings.Contains(rendered, "SENTINEL-SECTION") {
					t.Errorf(
						"provider key %q renders a %s value: %s",
						key,
						shape,
						rendered,
					)
				}
				if !strings.Contains(rendered, redactedPlaceholder) {
					t.Errorf(
						"provider key %q with a %s value is not "+
							"redacted: %s",
						key,
						shape,
						rendered,
					)
				}
			})
		}
	}
}

// TestProviderConfigSectionKeyNilValue pins that an explicitly empty
// section renders as itself. A nil discloses nothing, and "tls: " with
// nothing under it is what an operator needs to see about their file.
func TestProviderConfigSectionKeyNilValue(t *testing.T) {
	t.Parallel()

	rendered := providerConfigValue(reflect.ValueOf(
		map[string]any{"tls": nil},
	)).String()
	if !strings.Contains(rendered, "<nil>") {
		t.Errorf("nil section is not rendered as nil: %s", rendered)
	}
}

func TestProviderConfigTLSSectionIsWalked(t *testing.T) {
	t.Parallel()
	rendered := providerConfigValue(
		reflect.ValueOf(map[string]any{"tls": map[string]any{
			"mode": "manual", "certFilePath": "/etc/dingo/api.crt", "token": "secret",
		}}),
	).String()
	if !strings.Contains(rendered, "manual") ||
		!strings.Contains(rendered, "/etc/dingo/api.crt") ||
		strings.Contains(rendered, "secret") {
		t.Errorf("tls section rendered incorrectly: %s", rendered)
	}
}

// TestClassedValueURIShapeFailsClosed covers the same value-shape
// dimension for a URI-classified value. Only a shape holding strings can
// have its credentials removed; any other shape cannot be transformed at
// all, so it is redacted instead of rendered untransformed.
func TestClassedValueURIShapeFailsClosed(t *testing.T) {
	t.Parallel()

	dsn := "postgres://dingo:SENTINEL-SHAPE-PASSWORD@db.example/dingo"
	shapes := map[string]any{
		"sliceOfAny":  []any{dsn},
		"mapOfAny":    map[string]any{"primary": dsn},
		"mapOfNonStr": map[string][]string{"primary": {dsn}},
	}
	for shape, value := range shapes {
		t.Run(shape, func(t *testing.T) {
			t.Parallel()

			rendered := classedValue(
				reflect.ValueOf(value),
				logURI,
			).String()
			if strings.Contains(rendered, "SENTINEL-SHAPE-PASSWORD") {
				t.Errorf("URI %s leaks its credential: %s", shape, rendered)
			}
			// The same shape under a plain classification is rendered:
			// failing closed is the URI rule, not a blanket one.
			plain := classedValue(reflect.ValueOf(value), logPlain).String()
			if !strings.Contains(plain, "db.example") {
				t.Errorf("plain %s dropped its value: %s", shape, plain)
			}
		})
	}
}

// TestKoiosParityBaseURLIsRedactedAsURI pins that the self-hosted Koios host is
// classified as a URI rather than a plain field.
//
// An operator can put credentials in it — as userinfo, or as a credential-shaped
// query parameter — exactly as they can in Mithril.AggregatorURL. A plain
// classification renders the field unchanged, which would write those
// credentials into the log (CWE-532).
func TestKoiosParityBaseURLIsRedactedAsURI(t *testing.T) {
	t.Parallel()

	if !slices.Contains(logHTTPURLConfigFields, "KoiosParity.BaseURL") {
		t.Fatal("KoiosParity.BaseURL must be classified as a URL field")
	}
	if slices.Contains(logPlainConfigFields, "KoiosParity.BaseURL") {
		t.Fatal("KoiosParity.BaseURL must not also be a plain field")
	}

	cfg := Config{}
	cfg.KoiosParity.BaseURL =
		"https://dingo:SENTINEL-KOIOS-PASSWORD@koios.example/api/v1"
	rendered := fmt.Sprint(cfg.LogValue())
	if strings.Contains(rendered, "SENTINEL-KOIOS-PASSWORD") {
		t.Errorf("KoiosParity.BaseURL leaks its credential: %s", rendered)
	}
	if !strings.Contains(rendered, "koios.example") {
		t.Errorf(
			"KoiosParity.BaseURL should still show its host: %s",
			rendered,
		)
	}
}

func TestRedactCredentialsInText(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   string
		want string
		gone []string
	}{
		{
			name: "userinfo",
			in:   `Get "https://alice:hunter2@agg.example/x": timeout`,
			gone: []string{"alice", "hunter2"},
			want: `Get "https://***redacted***@agg.example/x": timeout`,
		},
		{
			name: "credential params",
			in: "https://s3.example/o?X-Amz-Credential=AKIA123&" +
				"authorization=Bearer9&access_id=id77&part=1 failed",
			gone: []string{"AKIA123", "Bearer9", "id77"},
		},
		{
			name: "benign params",
			in:   "https://h.example/p?design=a&keyboard=b: refused",
			want: "https://h.example/p?design=a&keyboard=b: refused",
		},
		{
			name: "multiple urls",
			in: "from https://u:p1@a.example/ to " +
				"http://v:p2@b.example/?token=t3",
			gone: []string{"p1", "p2", "t3"},
		},
		{
			name: "escaped quotes",
			in:   `Get \"https://u:pw9@h.example/a?api_key=k9\": EOF`,
			gone: []string{"pw9", "k9"},
		},
		{
			name: "no url",
			in:   "design=1 keyboard=2 at 10:00@home",
			want: "design=1 keyboard=2 at 10:00@home",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := RedactCredentialsInText(tt.in)
			for _, g := range tt.gone {
				require.NotContains(t, got, g)
			}
			if tt.want != "" {
				require.Equal(t, tt.want, got)
			}
		})
	}
}

func TestRedactSchemelessMySQLDSNWithSlashInPassword(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, in, want string }{
		{
			name: "slash in password",
			in:   "dingo:SENTINEL/PASS@tcp(db.example:3306)/dingo",
			want: "dingo:" + redactedPlaceholder +
				"@tcp(db.example:3306)/dingo",
		},
		{
			name: "slash in password with params",
			in:   "dingo:SENTINEL/PA/SS@tcp(db.example:3306)/dingo?parseTime=true",
			want: "dingo:" + redactedPlaceholder +
				"@tcp(db.example:3306)/dingo?parseTime=true",
		},
		{
			name: "no slash is unchanged in shape",
			in:   "dingo:SENTINEL@tcp(db.example:3306)/dingo",
			want: "dingo:" + redactedPlaceholder +
				"@tcp(db.example:3306)/dingo",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := redactURICredentials(tc.in); got != tc.want {
				t.Errorf("redactURICredentials(%q) = %q, want %q",
					tc.in, got, tc.want)
			}
		})
	}
}

func TestConfigLogValueOmitsHTTPUsernameCredentials(t *testing.T) {
	t.Parallel()

	cfg := Config{
		BarkEventSources: []BarkEventSource{{
			Name: "relay",
			URL:  "https://SENTINEL-EVENT-USER@relay.example:9090",
		}},
	}
	cfg.KoiosParity.BaseURL = "https://SENTINEL-KOIOS-USER@koios.example/api/v1"
	rendered := fmt.Sprint(cfg.LogValue())
	for _, secret := range []string{
		"SENTINEL-KOIOS-USER", "SENTINEL-EVENT-USER",
	} {
		if strings.Contains(rendered, secret) {
			t.Errorf("config log leaks %s: %s", secret, rendered)
		}
	}
	for _, host := range []string{"koios.example", "relay.example"} {
		if !strings.Contains(rendered, host) {
			t.Errorf("config log dropped host %s: %s", host, rendered)
		}
	}
}

// TestConfigLogValueOmitsUsernameOnlyURLCredentials covers URL fields whose
// username alone can carry a credential, because net/http sends userinfo as
// Basic authentication.
func TestConfigLogValueOmitsUsernameOnlyURLCredentials(t *testing.T) {
	t.Parallel()

	const secret = "SENTINEL-USERNAME-ONLY"
	setHosts := func(c *Config, v string) {
		c.BarkBlockDownloadHosts = []string{v}
	}
	tests := []struct {
		name string
		set  func(*Config, string)
		url  string
		host string
	}{
		{
			"BarkBaseUrl",
			func(c *Config, v string) { c.BarkBaseUrl = v },
			"https://" + secret + "@bark.example/api",
			"bark.example",
		},
		{
			"BarkBlockDownloadHosts",
			setHosts,
			"https://" + secret + "@blocks.example",
			"blocks.example",
		},
		{
			"BarkBlockDownloadHosts without scheme",
			setHosts,
			secret + "@blocks.example:8443",
			"blocks.example:8443",
		},
		{
			"Mithril.AggregatorURL",
			func(c *Config, v string) { c.Mithril.AggregatorURL = v },
			"https://" + secret + "@aggregator.example/aggregator",
			"aggregator.example",
		},
		{
			"Mithril.Server.PublicBaseURL",
			func(c *Config, v string) { c.Mithril.Server.PublicBaseURL = v },
			"https://" + secret + "@public.example",
			"public.example",
		},
		{
			"Mithril.Server.RedirectBaseURL",
			func(c *Config, v string) { c.Mithril.Server.RedirectBaseURL = v },
			"https://" + secret + "@cdn.example/base",
			"cdn.example",
		},
		{
			"OffchainMetadata.IPFSGatewayURL",
			func(c *Config, v string) { c.OffchainMetadata.IPFSGatewayURL = v },
			"https://" + secret + "@ipfs.example/ipfs/",
			"ipfs.example",
		},
		{
			"TracingEndpoint",
			func(c *Config, v string) { c.TracingEndpoint = v },
			"http://" + secret + "@collector.example:4318",
			"collector.example",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var cfg Config
			tc.set(&cfg, tc.url)
			rendered := fmt.Sprint(cfg.LogValue())
			if strings.Contains(rendered, secret) {
				t.Errorf("%s leaks its username: %s", tc.name, rendered)
			}
			if !strings.Contains(rendered, tc.host) {
				t.Errorf("%s dropped host %s: %s", tc.name, tc.host, rendered)
			}
		})
	}
}

// TestConfigLogValueOmitsUsernameBeforeCredentialParams covers a
// credential-named parameter that follows the userinfo: scanning it first
// would consume the '@' that ends the userinfo and leave the username
// looking like a host.
func TestConfigLogValueOmitsUsernameBeforeCredentialParams(t *testing.T) {
	t.Parallel()

	const secret = "SENTINEL-USER-BEFORE-PARAMS"
	for _, raw := range []string{
		"https://" + secret + "&token=x@bark.example",
		"https://" + secret + "?apiKey=x@bark.example",
		"https://" + secret + ";password=x@bark.example",
		"https://" + secret + "&token=x&password=y@bark.example",
		"HTTPS://" + secret + "&token=x@bark.example",
	} {
		t.Run(raw, func(t *testing.T) {
			t.Parallel()

			for name, set := range map[string]func(*Config, string){
				"BarkBaseUrl": func(c *Config, v string) { c.BarkBaseUrl = v },
				"BarkBlockDownloadHosts": func(c *Config, v string) {
					c.BarkBlockDownloadHosts = []string{v}
				},
				"BarkBlockDownloadHosts without scheme": func(c *Config, v string) {
					c.BarkBlockDownloadHosts = []string{
						strings.TrimPrefix(strings.TrimPrefix(v, "HTTPS://"), "https://"),
					}
				},
				"Mithril.AggregatorURL": func(c *Config, v string) {
					c.Mithril.AggregatorURL = v
				},
			} {
				var cfg Config
				set(&cfg, raw)
				if rendered := fmt.Sprint(cfg.LogValue()); strings.Contains(rendered, secret) {
					t.Errorf("%s leaks its username: %s", name, rendered)
				}
			}
			if got := RedactCredentialsInText("fetch " + raw + " failed"); strings.Contains(got, secret) {
				t.Errorf("RedactCredentialsInText leaks its username: %s", got)
			}
		})
	}
}

// TestConfigLogValueRedactsMalformedHTTPURLs covers Koios and Bark event
// source URLs that are not absolute HTTP(S) URLs. The Koios base URL is
// validated only when its client is built, after the startup configuration
// log, so such a value must not reach the log.
func TestConfigLogValueRedactsMalformedHTTPURLs(t *testing.T) {
	t.Parallel()

	const secret = "SENTINEL-MALFORMED-URL"
	for _, raw := range []string{
		"ftp://dingo:" + secret + "@koios.example/api/v1",
		"dingo:" + secret + "@koios.example/api/v1",
		"http:/dingo:" + secret + "@koios.example",
		secret + "@koios.example/api/v1",
	} {
		cfg := Config{
			BarkEventSources: []BarkEventSource{{Name: "relay", URL: raw}},
		}
		cfg.KoiosParity.BaseURL = raw
		rendered := fmt.Sprint(cfg.LogValue())
		if strings.Contains(rendered, secret) {
			t.Errorf("config log leaks %q: %s", raw, rendered)
		}
	}
}

// TestRedactionFailsClosedOnAmbiguousUserinfo covers values whose userinfo
// an operator wrote without percent-encoding, or whose authority does not
// parse at all. A '/', '?' or '#' in a password must not end the userinfo
// search before its '@', and a scheme URL that still does not parse once
// its credentials are removed is replaced whole: its authority cannot be
// told apart from a credential.
func TestRedactionFailsClosedOnAmbiguousUserinfo(t *testing.T) {
	t.Parallel()

	const secret = "SENTINELPW"
	redactors := map[string]func(string) string{
		"http":        redactHTTPURLCredentials,
		"url or path": redactURLCredentialsOrPath,
		"uri":         redactURICredentials,
	}
	tests := []struct {
		name string
		in   string
		want map[string]string
	}{
		{
			name: "no at and a password in the port",
			in:   "http://db:" + secret,
			want: map[string]string{
				"http":        redactedPlaceholder,
				"url or path": redactedPlaceholder,
				"uri":         redactedPlaceholder,
			},
		},
		{
			name: "no at and a password in the port before a path",
			in:   "https://db:" + secret + "/api/v1",
			want: map[string]string{
				"http":        redactedPlaceholder,
				"url or path": redactedPlaceholder,
				"uri":         redactedPlaceholder,
			},
		},
		{
			name: "slash in the password",
			in:   "http://user:pa/" + secret + "@host.example/path",
			want: map[string]string{
				"http":        "http://" + redactedPlaceholder + "@host.example/path",
				"url or path": "http://" + redactedPlaceholder + "@host.example/path",
				"uri":         "http://user:" + redactedPlaceholder + "@host.example/path",
			},
		},
		{
			name: "question mark in the password",
			in:   "https://user:pa?" + secret + "@host.example/path",
			want: map[string]string{
				"http":        "https://" + redactedPlaceholder + "@host.example/path",
				"url or path": "https://" + redactedPlaceholder + "@host.example/path",
				"uri":         "https://user:" + redactedPlaceholder + "@host.example/path",
			},
		},
		{
			name: "hash in the password",
			in:   "https://user:pa#" + secret + "@host.example/path",
			want: map[string]string{
				"http":        "https://" + redactedPlaceholder + "@host.example/path",
				"url or path": "https://" + redactedPlaceholder + "@host.example/path",
				"uri":         "https://user:" + redactedPlaceholder + "@host.example/path",
			},
		},
		{
			name: "at and slash in the password",
			in:   "http://user:p@a/" + secret + "@host.example",
			want: map[string]string{
				"http":        "http://" + redactedPlaceholder + "@host.example",
				"url or path": "http://" + redactedPlaceholder + "@host.example",
				"uri":         "http://user:" + redactedPlaceholder + "@host.example",
			},
		},
		{
			name: "slash in a username credential",
			in:   "https://to/" + secret + "@host.example/api",
			want: map[string]string{
				"http":        "https://" + redactedPlaceholder + "@host.example/api",
				"url or path": "https://" + redactedPlaceholder + "@host.example/api",
			},
		},
		{
			name: "database URL with a slash in the password",
			in:   "postgres://dingo:pa/" + secret + "@db.example:5432/dingo",
			want: map[string]string{
				"uri": "postgres://dingo:" + redactedPlaceholder +
					"@db.example:5432/dingo",
			},
		},
		{
			name: "schemeless DSN without a database segment",
			in:   "dingo:pa/" + secret + "@tcp(db.example:3306)",
			want: map[string]string{
				"uri": "dingo:" + redactedPlaceholder + "@tcp(db.example:3306)",
			},
		},
		{
			name: "schemeless DSN with a trailing slash in the password",
			in:   "dingo:" + secret + "/@tcp(db.example:3306)",
			want: map[string]string{
				"uri": "dingo:" + redactedPlaceholder + "@tcp(db.example:3306)",
			},
		},
		{
			name: "well formed URL is unchanged",
			in:   "https://koios.example/api/v1?network=preview",
			want: map[string]string{
				"http":        "https://koios.example/api/v1?network=preview",
				"url or path": "https://koios.example/api/v1?network=preview",
				"uri":         "https://koios.example/api/v1?network=preview",
			},
		},
	}
	for _, tc := range tests {
		for name, redact := range redactors {
			want, ok := tc.want[name]
			if !ok {
				continue
			}
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				t.Parallel()

				got := redact(tc.in)
				require.NotContains(t, got, secret)
				require.Equal(t, want, got)
			})
		}
	}
}

// TestRedactCredentialsInTextFailsClosed covers URLs in free text that do
// not parse once their credentials are removed. net/url describes the
// offending part of such a URL in a second quoted fragment, so the whole
// text is replaced.
func TestRedactCredentialsInTextFailsClosed(t *testing.T) {
	t.Parallel()

	const secret = "SENTINELPW"
	for _, in := range []string{
		`parse "http://db:` + secret + `": invalid port ":` + secret +
			`" after host`,
		"Get https://user:pa/" + secret + "@agg.example/x: timeout",
		"Get https://user:pa?" + secret + "@agg.example/x: timeout",
	} {
		got := RedactCredentialsInText(in)
		require.NotContains(t, got, secret, "input %q", in)
	}
	require.Equal(t,
		"dial https://agg.example:443, refused",
		RedactCredentialsInText("dial https://agg.example:443, refused"),
	)
}
