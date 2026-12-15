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

package main

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/health"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

// freeLoopbackPort returns a port nothing holds. The tests using it are
// sequential, so no other test of the package takes the port before the code
// under test binds it.
func freeLoopbackPort(t *testing.T) uint {
	t.Helper()
	return freeLoopbackPorts(t, 1)[0]
}

// freeLoopbackPorts returns n distinct ports nothing holds. Every listener
// stays open until all n are chosen, so no two calls return the same port.
func freeLoopbackPorts(t *testing.T, n int) []uint {
	t.Helper()
	listeners := make([]net.Listener, 0, n)
	ports := make([]uint, 0, n)
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listeners = append(listeners, ln)
		_, port, err := net.SplitHostPort(ln.Addr().String())
		require.NoError(t, err)
		parsed, err := strconv.ParseUint(port, 10, 16)
		require.NoError(t, err)
		ports = append(ports, uint(parsed))
	}
	for _, ln := range listeners {
		require.NoError(t, ln.Close())
	}
	return ports
}

// lockMetadataStore holds the sqlite metadata file under an exclusive lock, so
// opening the store blocks the way a long migration does, until release.
func lockMetadataStore(t *testing.T, dir string) (release func()) {
	t.Helper()
	db, err := sql.Open(
		"sqlite", "file:"+filepath.Join(dir, "metadata.sqlite"),
	)
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		"PRAGMA locking_mode=EXCLUSIVE",
		"BEGIN IMMEDIATE",
		"COMMIT",
	} {
		_, err := db.Exec(stmt)
		require.NoError(t, err, stmt)
	}
	var once bool
	release = func() {
		if !once {
			once = true
			require.NoError(t, db.Close())
		}
	}
	t.Cleanup(release)
	return release
}

// A data directory v0.94.2 left holds its node settings in the metadata
// store, so settings resolution opens it and runs its migrations. Serving
// starts must answer the health probe throughout, live and not ready, and
// hand the same socket to the preflight.
//
// Not t.Parallel: settings resolution publishes the process-wide config
// snapshot.
func TestResolveStartupSettingsServesHealthProbeWhileStoreOpens(t *testing.T) {
	saved := config.GetConfig()
	t.Cleanup(func() { config.PublishConfig(saved) })

	dir := t.TempDir()
	template, err := dbtest.MetadataTemplateBytes()
	require.NoError(t, err)
	require.NoError(t, dbtest.SeedMetadataTemplateBytes(dir, template))
	release := lockMetadataStore(t, dir)

	cfg := config.GetConfig()
	cfg.DatabasePath = dir
	cfg.BindAddr = "127.0.0.1"
	cfg.HealthPort = freeLoopbackPort(t)
	addr := net.JoinHostPort(
		"127.0.0.1", strconv.FormatUint(uint64(cfg.HealthPort), 10),
	)

	type result struct {
		probes *startupProbes
		err    error
	}
	done := make(chan result, 1)
	go func() {
		probes, err := resolveStartupSettings(
			cfg, config.RunModeServe, slog.New(slog.DiscardHandler),
		)
		done <- result{probes, err}
	}()

	client := testutil.NewHTTPClient(t)
	client.Timeout = 2 * time.Second
	get := func(path string) (int, error) {
		resp, err := client.Get("http://" + addr + path)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, nil
	}

	// The store is locked, so resolution is still running whenever this
	// answers; the listener must come up inside that window.
	var live int
	var finished *result
	testutil.WaitForCondition(t, func() bool {
		select {
		case r := <-done:
			finished = &r
			return true
		default:
		}
		code, err := get(health.PathLive)
		live = code
		return err == nil
	}, testutil.AsyncWait,
		"the health port must answer while settings resolution opens the store",
	)
	require.Nil(
		t, finished,
		"settings resolution finished while the store was locked",
	)
	require.Equal(t, http.StatusOK, live)
	ready, err := get(health.PathReady)
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, ready)

	release()
	r := testutil.RequireReceive(
		t, done, testutil.AsyncWait,
		"settings resolution did not finish after the lock was released",
	)
	require.NoError(t, r.err)
	require.NotNil(t, r.probes)
	t.Cleanup(func() { r.probes.shutdown(context.Background()) })

	live, err = get(health.PathLive)
	require.NoError(t, err, "the listener must stay up after resolution")
	require.Equal(t, http.StatusOK, live)
	require.Len(t, r.probes.byChain, 1)
	for chain := range r.probes.byChain {
		probe, found := r.probes.take(chain)
		require.True(t, found)
		require.NotNil(t, probe)
		served := serveHealthProbe(
			slog.New(slog.DiscardHandler), "startup", probe,
		)
		require.NotNil(
			t, served,
			"the preflight serves the bound socket, it does not rebind",
		)
		t.Cleanup(func() { _ = served.Shutdown(context.Background()) })
		require.Equal(t, addr, probe.listener.Addr().String())
	}
	_, found := r.probes.take("missing")
	require.False(t, found)
}

// Only a start that runs the node serves the probe; load and the one-shot
// commands bind nothing.
//
// Not t.Parallel: settings resolution publishes the process-wide config
// snapshot.
func TestResolveStartupSettingsBindsNothingWhenNotServing(t *testing.T) {
	saved := config.GetConfig()
	t.Cleanup(func() { config.PublishConfig(saved) })

	for _, mode := range []config.RunMode{
		config.RunModeLoad, config.RunModeDatabase, config.RunModeSync,
	} {
		cfg := config.GetConfig()
		cfg.DatabasePath = filepath.Join(t.TempDir(), "absent")
		cfg.BindAddr = "127.0.0.1"
		cfg.HealthPort = freeLoopbackPort(t)

		probes, err := resolveStartupSettings(
			cfg, mode, slog.New(slog.DiscardHandler),
		)
		require.NoError(t, err)
		require.Nil(t, probes, string(mode))
		ln, err := net.Listen("tcp", net.JoinHostPort(
			"127.0.0.1", strconv.FormatUint(uint64(cfg.HealthPort), 10),
		))
		require.NoError(t, err, "%s must not hold the health port", mode)
		require.NoError(t, ln.Close())
	}
}

// Each named chain gets its own startup probe on its own port, keyed by the
// name serveRun reads back from ChainConfigs. A probe serveRun cannot find
// keeps its port while node.Run tries to bind it.
//
// Not t.Parallel: LoadConfig and settings resolution publish the
// process-wide config snapshot.
func TestResolveStartupSettingsHandsEachChainItsProbe(t *testing.T) {
	saved := config.GetConfig()
	t.Cleanup(func() { config.PublishConfig(saved) })

	dir := t.TempDir()
	free := freeLoopbackPorts(t, 2)
	ports := map[string]uint{
		"cardano-a": free[0],
		"cardano-b": free[1],
	}
	yaml := "chains:\n"
	for _, name := range []string{"cardano-a", "cardano-b"} {
		yaml += "  " + name + ":\n" +
			"    bindAddr: 127.0.0.1\n" +
			"    healthPort: " +
			strconv.FormatUint(uint64(ports[name]), 10) + "\n" +
			"    databasePath: " +
			filepath.Join(dir, name, "absent") + "\n"
	}
	configFile := filepath.Join(dir, "dingo.yaml")
	require.NoError(t, os.WriteFile(configFile, []byte(yaml), 0o600))
	cfg, err := config.LoadConfig(configFile)
	require.NoError(t, err)
	require.True(t, cfg.HasNamedChains())

	probes, err := resolveStartupSettings(
		cfg, config.RunModeServe, slog.New(slog.DiscardHandler),
	)
	require.NoError(t, err)
	require.NotNil(t, probes)
	t.Cleanup(func() { probes.shutdown(context.Background()) })

	chains := cfg.ChainConfigs()
	require.Len(t, chains, len(ports))
	for _, chain := range chains {
		probe, found := probes.take(chain.Name)
		require.True(t, found, chain.Name)
		require.NotNil(t, probe, chain.Name)
		require.NoError(t, serveHealthProbe(
			slog.New(slog.DiscardHandler), "startup", probe,
		).Shutdown(context.Background()))
		require.Equal(
			t,
			net.JoinHostPort(
				"127.0.0.1",
				strconv.FormatUint(uint64(ports[chain.Name]), 10),
			),
			probe.listener.Addr().String(),
			chain.Name,
		)
	}
	require.Empty(t, probes.byChain, "every startup probe is handed over")
}
