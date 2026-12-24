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

package plugin

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

type testConfig struct {
	Value string `yaml:"value"`
}

type testDeps struct {
	Suffix string
}

type testInstance struct {
	name      string
	events    *[]string
	startErr  error
	stopCount int
}

type nilMapInstance map[string]struct{}

func (i nilMapInstance) Start(context.Context) error {
	i["started"] = struct{}{}
	return nil
}

func (nilMapInstance) Stop(context.Context) error {
	return nil
}

func (i *testInstance) Start(context.Context) error {
	*i.events = append(*i.events, "start:"+i.name)
	return i.startErr
}

func (i *testInstance) Stop(context.Context) error {
	i.stopCount++
	*i.events = append(*i.events, "stop:"+i.name)
	return nil
}

func registerTestProvider(
	t *testing.T,
	host *Host,
	cap Capability,
	name string,
	events *[]string,
	startErr error,
) {
	t.Helper()
	descriptor := Descriptor{Capability: cap, Name: name, Description: name}
	if strings.HasPrefix(cap.Name(), "api.") {
		descriptor.Storage = StorageRequirements{
			Tier: StorageTierCore,
			Features: []StorageFeature{
				StorageFeature("test-" + cap.Name()),
			},
		}
	}
	err := Register(
		host,
		descriptor,
		func() testConfig { return testConfig{Value: "default"} },
		func(_ context.Context, cfg testConfig, deps testDeps) (string, Instance, error) {
			return cfg.Value + deps.Suffix, &testInstance{
				name:     name,
				events:   events,
				startErr: startErr,
			}, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
}

func TestRegisterResolveAndStop(t *testing.T) {
	host := NewHost()
	var events []string
	registerTestProvider(t, host, CapabilityMempool, "default", &events, nil)

	service, err := Resolve[string](
		context.Background(),
		host,
		CapabilityMempool,
		"default",
		map[string]any{"value": "configured"},
		testDeps{Suffix: "!"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if service != "configured!" {
		t.Fatalf("service = %q", service)
	}
	if err := host.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := host.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"start:default", "stop:default"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestRegisterAPIProviderRequiresStorageDeclaration(t *testing.T) {
	t.Parallel()

	err := Register(
		NewHost(),
		Descriptor{Capability: CapabilityAPIBlockfrost, Name: "custom"},
		func() testConfig { return testConfig{} },
		func(
			context.Context, testConfig, testDeps,
		) (string, Instance, error) {
			return "", &testInstance{}, nil
		},
	)
	require.ErrorContains(t, err, "must declare storage requirements")
}

func TestRegisterStorageTierRequiresNamedFeature(t *testing.T) {
	t.Parallel()

	err := Register(
		NewHost(),
		Descriptor{
			Capability: CapabilityAPIBlockfrost,
			Name:       "custom",
			Storage: StorageRequirements{
				Tier: StorageTierCore,
			},
		},
		func() testConfig { return testConfig{} },
		func(
			context.Context, testConfig, testDeps,
		) (string, Instance, error) {
			return "", &testInstance{}, nil
		},
	)
	require.ErrorContains(t, err, "requires at least one feature")
}

func TestProviderStorageRequirementsAreDefensivelyCopied(t *testing.T) {
	t.Parallel()

	host := NewHost()
	features := []StorageFeature{"custom-index"}
	optional := []OptionalStorageFeature{{
		Feature: "optional-index", ConfigKey: "optionalIndex",
	}}
	descriptor := Descriptor{
		Capability: CapabilityAPIBlockfrost,
		Name:       "custom",
		Storage: StorageRequirements{
			Tier: StorageTierAPI, Features: features, OptionalFeatures: optional,
		},
	}
	require.NoError(t, Register(
		host, descriptor,
		func() testConfig { return testConfig{} },
		func(
			context.Context, testConfig, testDeps,
		) (string, Instance, error) {
			return "", &testInstance{}, nil
		},
	))
	features[0] = "mutated"
	optional[0].Feature = "mutated-optional"

	registered, ok := host.ProviderDescriptor(
		CapabilityAPIBlockfrost, "custom",
	)
	require.True(t, ok)
	require.Equal(
		t,
		[]StorageFeature{"custom-index"},
		registered.Storage.Features,
	)
	require.Equal(t, []OptionalStorageFeature{{
		Feature: "optional-index", ConfigKey: "optionalIndex",
	}}, registered.Storage.OptionalFeatures)
	registered.Storage.Features[0] = "mutated-again"
	registered.Storage.OptionalFeatures[0].Feature = "mutated-again"
	require.Equal(t,
		[]StorageFeature{"custom-index"},
		host.Providers()[0].Storage.Features,
	)
	require.Equal(t, []OptionalStorageFeature{{
		Feature: "optional-index", ConfigKey: "optionalIndex",
	}}, host.Providers()[0].Storage.OptionalFeatures)
}

func TestOptionalStorageFeaturesResolveFromBooleanConfig(t *testing.T) {
	t.Parallel()
	requirements := StorageRequirements{
		Tier:     StorageTierCore,
		Features: []StorageFeature{"always"},
		OptionalFeatures: []OptionalStorageFeature{{
			Feature: "optional", ConfigKey: "enableOptional",
		}},
	}
	for name, config := range map[string]map[string]any{
		"absent": nil,
		"false":  {"enableOptional": false},
	} {
		t.Run(name, func(t *testing.T) {
			resolved, err := requirements.Resolve(config)
			require.NoError(t, err)
			require.Equal(t, []StorageFeature{"always"}, resolved.Features)
		})
	}
	resolved, err := requirements.Resolve(map[string]any{"enableOptional": true})
	require.NoError(t, err)
	require.Equal(t, []StorageFeature{"always", "optional"}, resolved.Features)
	_, err = requirements.Resolve(map[string]any{"enableOptional": "yes"})
	require.ErrorContains(t, err, "must be a boolean")
}

func TestRegisterRejectsDuplicateOptionalStorageFeature(t *testing.T) {
	t.Parallel()
	err := Register(
		NewHost(),
		Descriptor{
			Capability: CapabilityAPIBlockfrost,
			Name:       "custom",
			Storage: StorageRequirements{
				Tier:     StorageTierCore,
				Features: []StorageFeature{"same"},
				OptionalFeatures: []OptionalStorageFeature{{
					Feature: "same", ConfigKey: "same",
				}},
			},
		},
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) {
			return "", &testInstance{}, nil
		},
	)
	require.ErrorContains(t, err, `storage feature "same" is duplicated`)
}

func TestResolveProviderDoesNotConstrainServiceType(t *testing.T) {
	host := NewHost()
	var events []string
	registerTestProvider(
		t,
		host,
		CapabilityAPIBlockfrost,
		"custom",
		&events,
		nil,
	)

	err := ResolveProvider(
		context.Background(),
		host,
		CapabilityAPIBlockfrost,
		"custom",
		nil,
		testDeps{Suffix: "!"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"start:custom", "stop:custom"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestDuplicateAndUnknownConfigRejected(t *testing.T) {
	host := NewHost()
	var events []string
	registerTestProvider(t, host, CapabilityMempool, "default", &events, nil)
	err := Register(
		host,
		Descriptor{Capability: CapabilityMempool, Name: "default"},
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) { return "", Lifecycle{}, nil },
	)
	if err == nil || !strings.Contains(err.Error(), "already registered") {
		t.Fatalf("unexpected duplicate error: %v", err)
	}
	_, err = Resolve[string](
		context.Background(),
		host,
		CapabilityMempool,
		"default",
		map[string]any{"unknown": true},
		testDeps{},
	)
	if err == nil || !strings.Contains(err.Error(), "field unknown not found") {
		t.Fatalf("unexpected decode error: %v", err)
	}
}

func TestUnknownCapabilityRejected(t *testing.T) {
	host := NewHost()
	err := Register(host, Descriptor{Capability: "unknown", Name: "provider"},
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) {
			return "", Lifecycle{}, nil
		},
	)
	if err == nil ||
		!strings.Contains(err.Error(), "unknown plugin capability") {
		t.Fatalf("unexpected registration error: %v", err)
	}
	selection := Selection{}
	err = ApplyEnvironment("unknown", &selection, nil)
	if err == nil ||
		!strings.Contains(err.Error(), "unknown plugin capability") {
		t.Fatalf("unexpected environment error: %v", err)
	}
}

func TestMixedCaseProviderNameRejected(t *testing.T) {
	err := Register(
		NewHost(),
		Descriptor{Capability: CapabilityMempool, Name: "mixedCase"},
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) {
			return "", Lifecycle{}, nil
		},
	)
	if err == nil || !strings.Contains(err.Error(), "must be lowercase") {
		t.Fatalf("unexpected registration error: %v", err)
	}
}

func TestDeterministicListingAndStartupCleanup(t *testing.T) {
	host := NewHost()
	var events []string
	registerTestProvider(
		t,
		host,
		CapabilityStorageMetadata,
		"sqlite",
		&events,
		nil,
	)
	registerTestProvider(t, host, CapabilityStorageBlob, "memory", &events, nil)
	registerTestProvider(t, host, CapabilityStorageBlob, "badger", &events, nil)
	registerTestProvider(
		t,
		host,
		CapabilityMempool,
		"default",
		&events,
		errors.New("boom"),
	)

	providers := host.Providers()
	wantProviders := []Descriptor{
		{
			Capability:  CapabilityMempool,
			Name:        "default",
			Description: "default",
		},
		{
			Capability:  CapabilityStorageBlob,
			Name:        "badger",
			Description: "badger",
		},
		{
			Capability:  CapabilityStorageBlob,
			Name:        "memory",
			Description: "memory",
		},
		{
			Capability:  CapabilityStorageMetadata,
			Name:        "sqlite",
			Description: "sqlite",
		},
	}
	if !reflect.DeepEqual(providers, wantProviders) {
		t.Fatalf("providers = %#v, want %#v", providers, wantProviders)
	}
	if _, err := Resolve[string](context.Background(), host, CapabilityStorageBlob, "badger", nil, testDeps{}); err != nil {
		t.Fatal(err)
	}
	if _, err := Resolve[string](context.Background(), host, CapabilityStorageMetadata, "sqlite", nil, testDeps{}); err != nil {
		t.Fatal(err)
	}
	_, err := Resolve[string](
		context.Background(),
		host,
		CapabilityMempool,
		"default",
		nil,
		testDeps{},
	)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("unexpected start error: %v", err)
	}
	wantEvents := []string{
		"start:badger",
		"start:sqlite",
		"start:default",
		"stop:default",
	}
	if !reflect.DeepEqual(events, wantEvents) {
		t.Fatalf("events = %v, want %v", events, wantEvents)
	}
	if err := host.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	wantEvents = append(
		wantEvents,
		"stop:sqlite",
		"stop:badger",
	)
	if !reflect.DeepEqual(events, wantEvents) {
		t.Fatalf("events = %v, want %v", events, wantEvents)
	}
}

func TestApplyEnvironment(t *testing.T) {
	selection := Selection{
		Provider: "yaml",
		Config:   map[string]any{"capacity": 1},
	}
	err := ApplyEnvironment(CapabilityMempool, &selection, []string{
		"IGNORED=value",
		"DINGO_PLUGINS_MEMPOOL_PROVIDER=default",
		"DINGO_PLUGINS_MEMPOOL_CONFIG_CAPACITY=1048576",
		"DINGO_PLUGINS_MEMPOOL_CONFIG_EVICTION_WATERMARK=0.90",
	})
	if err != nil {
		t.Fatal(err)
	}
	if selection.Provider != "default" {
		t.Fatalf("provider = %q", selection.Provider)
	}
	if selection.Config["capacity"] != 1048576 {
		t.Fatalf("capacity = %#v", selection.Config["capacity"])
	}
	if selection.Config["evictionWatermark"] != 0.9 {
		t.Fatalf(
			"evictionWatermark = %#v",
			selection.Config["evictionWatermark"],
		)
	}
}

func TestApplyEnvironmentRejectsEmptyPathComponent(t *testing.T) {
	for _, entry := range []string{
		"DINGO_PLUGINS_MEMPOOL_CONFIG_DATA__DIR=x",
		"DINGO_PLUGINS_MEMPOOL_CONFIG_DATA_DIR_=x",
		"DINGO_PLUGINS_MEMPOOL_CONFIG__DATA_DIR=x",
	} {
		selection := Selection{}
		err := ApplyEnvironment(CapabilityMempool, &selection, []string{entry})
		if err == nil {
			t.Fatalf("%s: expected error for malformed path, got nil", entry)
		}
		if !strings.Contains(err.Error(), "empty path component") {
			t.Fatalf("%s: error = %v", entry, err)
		}
	}
}

func TestApplyEnvironmentReadsFileBackedConfig(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o700))
	tokenPath := filepath.Join(dir, "token")
	require.NoError(
		t,
		os.WriteFile(tokenPath, []byte("00123:true secret\n"), 0o600),
	)
	passwordPath := filepath.Join(dir, "password")
	require.NoError(t, os.WriteFile(passwordPath, []byte("from-file"), 0o600))
	selection := Selection{Config: map[string]any{"password": "from-yaml"}}
	err := ApplyEnvironment(CapabilityAPIMcp, &selection, []string{
		"DINGO_PLUGINS_API_MCP_CONFIG_AUTH_TOKEN_FILE=" + tokenPath,
		"DINGO_PLUGINS_API_MCP_CONFIG_PASSWORD_FILE=" + passwordPath,
	})
	require.NoError(t, err)
	// File contents are not parsed as YAML; trailing line endings are stripped.
	require.Equal(t, "00123:true secret", selection.Config["authToken"])
	require.Equal(t, "from-file", selection.Config["password"])
	require.NotContains(t, selection.Config, "authTokenFile")
}

func TestApplyEnvironmentRejectsLiteralAndFileForSameField(t *testing.T) {
	path := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(path, []byte("from-file"), 0o600))
	literal := "DINGO_PLUGINS_STORAGE_METADATA_CONFIG_PASSWORD=literal"
	file := "DINGO_PLUGINS_STORAGE_METADATA_CONFIG_PASSWORD_FILE=" + path
	for _, environ := range [][]string{{literal, file}, {file, literal}} {
		selection := Selection{}
		err := ApplyEnvironment(
			CapabilityStorageMetadata,
			&selection,
			environ,
		)
		require.ErrorContains(
			t,
			err,
			"DINGO_PLUGINS_STORAGE_METADATA_CONFIG_PASSWORD",
		)
		require.ErrorContains(t, err, "_FILE")
	}
}

func TestApplyEnvironmentEmptyFilePathMatchesEmptyLiteral(t *testing.T) {
	apply := func(entry string) map[string]any {
		selection := Selection{Config: map[string]any{"password": "yaml"}}
		require.NoError(t, ApplyEnvironment(
			CapabilityStorageMetadata,
			&selection,
			[]string{entry},
		))
		return selection.Config
	}
	literal := apply("DINGO_PLUGINS_STORAGE_METADATA_CONFIG_PASSWORD=")
	file := apply("DINGO_PLUGINS_STORAGE_METADATA_CONFIG_PASSWORD_FILE=")
	require.Equal(t, literal, file)
}

func TestApplyEnvironmentFileErrorNamesVariable(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	selection := Selection{}
	err := ApplyEnvironment(CapabilityStorageMetadata, &selection, []string{
		"DINGO_PLUGINS_STORAGE_METADATA_CONFIG_DSN_FILE=" + missing,
	})
	require.ErrorContains(
		t,
		err,
		"DINGO_PLUGINS_STORAGE_METADATA_CONFIG_DSN_FILE",
	)
}

func TestResolveRejectsTypedNilInstance(t *testing.T) {
	host := NewHost()
	err := Register(
		host,
		Descriptor{
			Capability:  CapabilityMempool,
			Name:        "typednil",
			Description: "typednil",
		},
		func() testConfig { return testConfig{} },
		func(_ context.Context, _ testConfig, _ testDeps) (string, Instance, error) {
			// Return a typed nil pointer as the Instance: the interface is
			// non-nil but wraps a nil *testInstance, which would panic in
			// Start if the nil-lifecycle guard only checked == nil.
			var inst *testInstance
			return "svc", inst, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Resolve[string](
		context.Background(),
		host,
		CapabilityMempool,
		"typednil",
		nil,
		testDeps{},
	)
	if err == nil {
		t.Fatal("expected error for typed-nil instance, got nil")
	}
	if !strings.Contains(err.Error(), "nil lifecycle") {
		t.Fatalf("error = %v, want nil lifecycle", err)
	}
}

func TestResolveRejectsTypedNilMapInstance(t *testing.T) {
	host := NewHost()
	err := Register(
		host,
		Descriptor{
			Capability:  CapabilityMempool,
			Name:        "typednilmap",
			Description: "typednilmap",
		},
		func() testConfig { return testConfig{} },
		func(_ context.Context, _ testConfig, _ testDeps) (string, Instance, error) {
			var inst nilMapInstance
			return "svc", inst, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Resolve[string](
		context.Background(),
		host,
		CapabilityMempool,
		"typednilmap",
		nil,
		testDeps{},
	)
	if err == nil {
		t.Fatal("expected error for typed-nil map instance, got nil")
	}
	if !strings.Contains(err.Error(), "nil lifecycle") {
		t.Fatalf("error = %v, want nil lifecycle", err)
	}
}

func TestStopCapabilityRacingWithResolveUnwindsNewInstance(t *testing.T) {
	host := NewHost()
	existingStopStarted := make(chan struct{})
	releaseExistingStop := make(chan struct{})
	racingStartFinished := make(chan struct{})
	releaseRacingStart := make(chan struct{})
	var releaseExistingOnce sync.Once
	var releaseRacingOnce sync.Once
	var existingStopStartedOnce sync.Once
	var racingStartFinishedOnce sync.Once
	releaseExisting := func() {
		releaseExistingOnce.Do(func() { close(releaseExistingStop) })
	}
	releaseRacing := func() {
		releaseRacingOnce.Do(func() { close(releaseRacingStart) })
	}
	t.Cleanup(releaseExisting)
	t.Cleanup(releaseRacing)

	var existingStops atomic.Int32
	var racingStops atomic.Int32
	register := func(
		name string,
		start func(context.Context) error,
		stop func(context.Context) error,
	) {
		t.Helper()
		err := Register(
			host,
			Descriptor{Capability: CapabilityMempool, Name: name},
			func() testConfig { return testConfig{} },
			func(
				context.Context,
				testConfig,
				testDeps,
			) (string, Instance, error) {
				return name, Lifecycle{
					StartFunc: start,
					StopFunc:  stop,
				}, nil
			},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	register(
		"existing",
		nil,
		func(context.Context) error {
			existingStops.Add(1)
			existingStopStartedOnce.Do(func() { close(existingStopStarted) })
			<-releaseExistingStop
			return nil
		},
	)
	register(
		"racing",
		func(context.Context) error {
			racingStartFinishedOnce.Do(func() { close(racingStartFinished) })
			<-releaseRacingStart
			return nil
		},
		func(context.Context) error {
			racingStops.Add(1)
			return nil
		},
	)

	_, err := Resolve[string](
		context.Background(),
		host,
		CapabilityMempool,
		"existing",
		nil,
		testDeps{},
	)
	if err != nil {
		t.Fatal(err)
	}

	resolveDone := make(chan error, 1)
	go func() {
		_, resolveErr := Resolve[string](
			context.Background(),
			host,
			CapabilityMempool,
			"racing",
			nil,
			testDeps{},
		)
		resolveDone <- resolveErr
	}()
	testutil.RequireReceive(
		t,
		racingStartFinished,
		3*time.Second,
		"racing provider start",
	)

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- host.StopCapability(
			context.Background(),
			CapabilityMempool,
		)
	}()
	testutil.RequireReceive(
		t,
		existingStopStarted,
		3*time.Second,
		"existing provider stop",
	)

	releaseRacing()
	err = testutil.RequireReceive(
		t,
		resolveDone,
		3*time.Second,
		"racing provider resolution",
	)
	if err == nil ||
		!strings.Contains(err.Error(), "stopped during resolution") {
		t.Fatalf("resolve error = %v, want capability stopped error", err)
	}
	if got := racingStops.Load(); got != 1 {
		t.Fatalf("racing provider stop count = %d, want 1", got)
	}

	releaseExisting()
	if err := testutil.RequireReceive(
		t,
		stopDone,
		3*time.Second,
		"capability stop",
	); err != nil {
		t.Fatal(err)
	}
	if got := existingStops.Load(); got != 1 {
		t.Fatalf("existing provider stop count = %d, want 1", got)
	}
	if err := host.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := racingStops.Load(); got != 1 {
		t.Fatalf("racing provider stop count after host stop = %d, want 1", got)
	}
}

func TestHostStopWaitsForInFlightStopCapability(t *testing.T) {
	t.Parallel()

	host := NewHost()
	stopStarted := make(chan struct{})
	releaseStop := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseStop) }) }
	defer release()
	var stopFinished atomic.Bool
	stopFailure := errors.New("capability drain failed")
	if err := Register(host, Descriptor{Capability: CapabilityStorageBlob, Name: "dependency"},
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) {
			return "dependency", Lifecycle{StopFunc: func(context.Context) error {
				if !stopFinished.Load() {
					return errors.New("dependency stopped before consumer")
				}
				return nil
			}}, nil
		}); err != nil {
		t.Fatal(err)
	}
	if _, err := Resolve[string](context.Background(), host, CapabilityStorageBlob, "dependency", nil, testDeps{}); err != nil {
		t.Fatal(err)
	}

	err := Register(
		host,
		Descriptor{Capability: CapabilityMempool, Name: "blocked"},
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) {
			return "blocked", Lifecycle{
				StopFunc: func(context.Context) error {
					close(stopStarted)
					<-releaseStop
					stopFinished.Store(true)
					return stopFailure
				},
			}, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Resolve[string](
		context.Background(), host, CapabilityMempool, "blocked", nil, testDeps{},
	); err != nil {
		t.Fatal(err)
	}

	capStopDone := make(chan error, 1)
	go func() {
		capStopDone <- host.StopCapability(context.Background(), CapabilityMempool)
	}()
	testutil.RequireReceive(t, stopStarted, 3*time.Second, "provider stop")

	hostStopDone := make(chan error, 1)
	go func() { hostStopDone <- host.Stop(context.Background()) }()

	select {
	case <-hostStopDone:
		t.Fatal("Host.Stop returned while a provider was still being stopped")
	case <-time.After(200 * time.Millisecond):
	}

	release()
	if err := testutil.RequireReceive(t, hostStopDone, 3*time.Second, "host stop"); !errors.Is(
		err,
		stopFailure,
	) ||
		strings.Contains(err.Error(), "dependency stopped") {
		t.Fatalf("Host.Stop error = %v", err)
	}
	if !stopFinished.Load() {
		t.Fatal("Host.Stop returned before provider teardown completed")
	}
	if err := testutil.RequireReceive(t, capStopDone, 3*time.Second, "capability stop"); !errors.Is(
		err,
		stopFailure,
	) {
		t.Fatal(err)
	}
}

func TestHostStopHonorsContextWhileWaitingForStopCapability(t *testing.T) {
	t.Parallel()

	host := NewHost()
	dependencyStopStarted := make(chan struct{}, 1)
	consumerStopStarted := make(chan struct{})
	consumerFinished := make(chan struct{})
	releaseConsumerStop := make(chan struct{})
	var releaseOnce sync.Once
	releaseConsumer := func() {
		releaseOnce.Do(func() { close(releaseConsumerStop) })
	}
	defer releaseConsumer()
	var dependencyStoppedAfterConsumer atomic.Bool
	consumerStopErr := errors.New("consumer stop failed")
	dependencyStopErr := errors.New("dependency stop failed")
	err := Register(
		host,
		Descriptor{Capability: CapabilityStorageBlob, Name: "dependency"},
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) {
			return "dependency", Lifecycle{StopFunc: func(context.Context) error {
				select {
				case <-consumerFinished:
					dependencyStoppedAfterConsumer.Store(true)
				default:
				}
				dependencyStopStarted <- struct{}{}
				return dependencyStopErr
			}}, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Resolve[string](
		context.Background(), host, CapabilityStorageBlob, "dependency", nil, testDeps{},
	); err != nil {
		t.Fatal(err)
	}

	err = Register(
		host,
		Descriptor{Capability: CapabilityMempool, Name: "consumer"},
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) {
			return "consumer", Lifecycle{
				StopFunc: func(context.Context) error {
					close(consumerStopStarted)
					<-releaseConsumerStop
					close(consumerFinished)
					return consumerStopErr
				},
			}, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Resolve[string](
		context.Background(), host, CapabilityMempool, "consumer", nil, testDeps{},
	); err != nil {
		t.Fatal(err)
	}
	capStopDone := make(chan error, 1)
	go func() {
		capStopDone <- host.StopCapability(
			context.Background(),
			CapabilityMempool,
		)
	}()
	testutil.RequireReceive(
		t,
		consumerStopStarted,
		3*time.Second,
		"consumer provider stop",
	)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		50*time.Millisecond,
	)
	defer cancel()
	if err := host.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Host.Stop error = %v, want deadline exceeded", err)
	}
	select {
	case <-dependencyStopStarted:
		t.Fatal("Host.Stop stopped a dependency before consumer teardown finished")
	default:
	}

	releaseConsumer()
	if err := testutil.RequireReceive(
		t,
		capStopDone,
		3*time.Second,
		"capability stop",
	); !errors.Is(err, consumerStopErr) {
		t.Fatalf("StopCapability error = %v, want consumer stop error", err)
	}
	testutil.RequireReceive(
		t,
		dependencyStopStarted,
		3*time.Second,
		"dependency stop after consumer teardown",
	)
	if !dependencyStoppedAfterConsumer.Load() {
		t.Fatal("dependency stop started before consumer teardown finished")
	}
	if err := host.Stop(context.Background()); !errors.Is(err, context.DeadlineExceeded) ||
		!errors.Is(err, consumerStopErr) || !errors.Is(err, dependencyStopErr) {
		t.Fatalf(
			"completed Host.Stop error = %v, want deadline and both provider stop errors",
			err,
		)
	}
}

func TestHostStopWithExpiredContextAndNoStopCapabilityInFlight(t *testing.T) {
	t.Parallel()

	host := NewHost()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := host.Stop(ctx); err != nil {
		t.Fatalf("Host.Stop error = %v, want nil with nothing in flight", err)
	}
}

// syncBuffer is an io.Writer safe for the concurrent writes of a Host's
// teardown goroutine and the reading test.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func registerStopFuncProvider(
	t *testing.T,
	host *Host,
	descriptor Descriptor,
	stop func(context.Context) error,
) {
	t.Helper()
	require.NoError(t, Register(
		host,
		descriptor,
		func() testConfig { return testConfig{} },
		func(context.Context, testConfig, testDeps) (string, Instance, error) {
			return descriptor.Name, Lifecycle{StopFunc: stop}, nil
		},
	))
	_, err := Resolve[string](
		context.Background(), host, descriptor.Capability, descriptor.Name,
		nil, testDeps{},
	)
	require.NoError(t, err)
}

func TestHostStopWaitsForDurableCloseAfterDeadline(t *testing.T) {
	t.Parallel()

	logs := &syncBuffer{}
	host := NewHost()
	host.SetLogger(slog.New(slog.NewTextHandler(logs, nil)))
	host.progressInterval = 5 * time.Millisecond

	stopStarted := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseStop := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseStop()
	var stopCtxErr atomic.Value
	registerStopFuncProvider(t, host, Descriptor{
		Capability:   CapabilityStorageBlob,
		Name:         "slow-store",
		DurableClose: true,
	}, func(ctx context.Context) error {
		close(stopStarted)
		<-release
		if err := ctx.Err(); err != nil {
			stopCtxErr.Store(err)
		}
		return nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- host.Stop(ctx) }()

	testutil.RequireReceive(t, stopStarted, 5*time.Second, "durable stop never started")
	<-ctx.Done()
	// The deadline has passed; Stop must still be waiting for the close.
	select {
	case err := <-done:
		t.Fatalf("Host.Stop abandoned a durable close at the deadline: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	testutil.WaitForCondition(t, func() bool {
		return strings.Contains(logs.String(), "slow-store")
	}, 5*time.Second, "no progress logged while the durable close ran")

	releaseStop()
	err := testutil.RequireReceive(t, done, 5*time.Second, "Host.Stop did not return after the close finished")
	require.NoError(t, err, "a completed durable close past the deadline is not an error")
	require.Nil(t, stopCtxErr.Load(), "durable stop received a cancelled context")
}

func TestHostStopKeepsDeadlineForNonDurableInstances(t *testing.T) {
	t.Parallel()

	host := NewHost()
	host.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	var durableStopped atomic.Bool
	registerStopFuncProvider(t, host, Descriptor{
		Capability:   CapabilityStorageBlob,
		Name:         "store",
		DurableClose: true,
	}, func(context.Context) error {
		durableStopped.Store(true)
		return nil
	})
	registerStopFuncProvider(t, host, Descriptor{
		Capability: CapabilityMempool,
		Name:       "consumer",
	}, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- host.Stop(ctx) }()
	err := testutil.RequireReceive(t, done, 5*time.Second, "Host.Stop did not return")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, durableStopped.Load(), "durable store must still be closed after a non-durable stop timed out")
}

// TestHostStopWaitsForInFlightDurableStopCapability covers a durable
// StopCapability that has already removed its instance from the started list:
// Host.Stop cannot see the instance there, yet must not return at its
// deadline while that close is still running.
func TestHostStopWaitsForInFlightDurableStopCapability(t *testing.T) {
	t.Parallel()

	host := NewHost()
	host.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	host.progressInterval = 5 * time.Millisecond
	stopStarted := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseStop := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseStop()
	registerStopFuncProvider(t, host, Descriptor{
		Capability:   CapabilityStorageBlob,
		Name:         "slow-store",
		DurableClose: true,
	}, func(context.Context) error {
		close(stopStarted)
		<-release
		return nil
	})

	capDone := make(chan error, 1)
	go func() {
		capDone <- host.StopCapability(context.Background(), CapabilityStorageBlob)
	}()
	testutil.RequireReceive(t, stopStarted, 5*time.Second, "durable stop never started")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- host.Stop(ctx) }()
	<-ctx.Done()
	select {
	case err := <-done:
		t.Fatalf("Host.Stop returned at its deadline during an in-flight durable close: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	releaseStop()
	require.NoError(t, testutil.RequireReceive(t, capDone, 5*time.Second, "StopCapability did not return"))
	require.NoError(t, testutil.RequireReceive(t, done, 5*time.Second, "Host.Stop did not return"))
}

func TestHostStopAccountsForCancellationAcrossDurableClose(t *testing.T) {
	t.Parallel()
	stopErr := errors.New("provider stop failed")
	for _, tc := range []struct {
		name                             string
		durableFirst                     bool
		ordinaryErr, durableErr, wantErr error
		wantCancellation                 bool
	}{
		{name: "successful ordinary stop after durable close", durableFirst: true},
		{name: "ordinary error after durable close", durableFirst: true, ordinaryErr: stopErr, wantErr: stopErr},
		{name: "ordinary cancellation error after durable close", durableFirst: true, ordinaryErr: context.Canceled, wantErr: context.Canceled, wantCancellation: true},
		{name: "ordinary stop consumes cancellation", wantErr: context.Canceled, wantCancellation: true},
		{name: "ordinary error before durable close", ordinaryErr: stopErr, wantErr: stopErr, wantCancellation: true},
		{name: "durable close error", durableFirst: true, durableErr: stopErr, wantErr: stopErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			host := NewHost()
			host.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var ordinaryCanceled, ordinaryContextPreserved, durableCanceled atomic.Bool
			registerOrdinary := func() {
				registerStopFuncProvider(t, host, Descriptor{Capability: CapabilityMempool, Name: "consumer"}, func(stopCtx context.Context) error {
					ordinaryCanceled.Store(stopCtx.Err() != nil)
					ordinaryContextPreserved.Store(stopCtx == ctx)
					if !tc.durableFirst {
						cancel()
					}
					return tc.ordinaryErr
				})
			}
			registerDurable := func() {
				registerStopFuncProvider(t, host, Descriptor{Capability: CapabilityStorageBlob, Name: "store", DurableClose: true}, func(stopCtx context.Context) error {
					cancel()
					durableCanceled.Store(stopCtx.Err() != nil)
					return tc.durableErr
				})
			}
			if tc.durableFirst {
				registerOrdinary()
				registerDurable()
			} else {
				registerDurable()
				registerOrdinary()
			}
			err := host.Stop(ctx)
			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
			}
			require.Equal(t, tc.wantCancellation, errors.Is(err, context.Canceled))
			require.True(t, ordinaryContextPreserved.Load(), "ordinary provider must retain the caller context")
			require.Equal(t, tc.durableFirst, ordinaryCanceled.Load())
			require.False(t, durableCanceled.Load(), "durable close must finish without cancellation")
		})
	}
}
