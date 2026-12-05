//go:build linux && devnet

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

package devnet

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/mithril"
	"github.com/blinklabs-io/dingo/topology"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeChainSyncMaterialization struct {
	events *[]string
}

type failingCloseMaterialization struct {
	chainSyncMaterialization
}

func (m failingCloseMaterialization) Close() error {
	return errors.Join(m.chainSyncMaterialization.Close(), errors.New("close"))
}

func (m *fakeChainSyncMaterialization) ImmutableDB() (*immutable.ImmutableDb, error) {
	*m.events = append(*m.events, "server-view")
	return &immutable.ImmutableDb{}, nil
}

func (m *fakeChainSyncMaterialization) ImmutableDBView(
	*mithril.CertifiedImmutablePrefix,
) (*immutable.ImmutableDb, error) {
	*m.events = append(*m.events, "explorer-view")
	return &immutable.ImmutableDb{}, nil
}

func (m *fakeChainSyncMaterialization) Close() error {
	*m.events = append(*m.events, "materialization-close")
	return nil
}

type fakeChainSyncProcess struct {
	name     string
	events   *[]string
	released bool
}

type failingStopChainSyncProcess struct {
	chainSyncProcess
}

type fakeChainSyncEvidence struct {
	events *[]string
}

type targetTimeChainSyncEvidence struct {
	chainSyncEvidence
	end time.Time
}

func (e *targetTimeChainSyncEvidence) End(
	start time.Time,
	end time.Time,
	duration time.Duration,
	target mithrilidentity.Point,
	observed chainSyncPointObservation,
) error {
	e.end = end
	return e.chainSyncEvidence.End(start, end, duration, target, observed)
}

type failingStartChainSyncEvidence struct {
	chainSyncEvidence
}

func (f failingStartChainSyncEvidence) Start(time.Time, time.Duration) error {
	return errors.New("measurement boundary")
}

func (e *fakeChainSyncEvidence) Prepare() error {
	*e.events = append(*e.events, "trial.preparation")
	return nil
}

func (e *fakeChainSyncEvidence) Track(
	n ExperimentNode,
	_ chainSyncProcess,
) error {
	*e.events = append(*e.events, "baseline:"+n.Process.Name)
	return nil
}

func (e *fakeChainSyncEvidence) Ready(
	_, _ mithrilidentity.Prefix,
) error {
	*e.events = append(*e.events, "trial.ready")
	return nil
}

func (e *fakeChainSyncEvidence) Start(time.Time, time.Duration) error {
	*e.events = append(*e.events, "trial.measurement.start")
	return nil
}

func (e *fakeChainSyncEvidence) End(
	_, _ time.Time,
	_ time.Duration,
	_ mithrilidentity.Point,
	_ chainSyncPointObservation,
) error {
	*e.events = append(
		*e.events,
		"trial.measurement.chainsync_prepared",
		"trial.measurement.end",
	)
	return nil
}

func (e *fakeChainSyncEvidence) Finish() error {
	*e.events = append(*e.events, "evidence-finish")
	return nil
}

func (p failingStopChainSyncProcess) Stop(ctx context.Context) error {
	return errors.Join(p.chainSyncProcess.Stop(ctx), errors.New("stop"))
}

func (p *fakeChainSyncProcess) Alive() error       { return nil }
func (p *fakeChainSyncProcess) VerifyState() error { return nil }
func (p *fakeChainSyncProcess) VerifyEndpoint(context.Context, string) error {
	return nil
}
func (p *fakeChainSyncProcess) Wait(context.Context) error { return nil }
func (p *fakeChainSyncProcess) ReleaseStartGate(
	recordBoundary func() error,
) error {
	if p.released {
		return errors.New("gate already released")
	}
	if err := recordBoundary(); err != nil {
		return err
	}
	p.released = true
	*p.events = append(*p.events, "gate-release:"+p.name)
	return nil
}
func (p *fakeChainSyncProcess) Stop(context.Context) error {
	*p.events = append(*p.events, "stop:"+p.name)
	return nil
}

func preparedChainSyncPlan(t *testing.T) NetworkExperiment {
	t.Helper()
	var reference experiment.IOProfileChainSyncReference
	found := false
	for _, entry := range experiment.IOProfileCatalog() {
		if entry.Name == "chainsync-early-byron-notracer" {
			reference = *entry.ChainSyncReference
			found = true
			break
		}
	}
	require.True(t, found)
	resolved := map[string]any{
		"name": "chainsync-early-byron-notracer", "scenario": "chainsync",
		"preset": reference.Preset, "cluster": nil,
		"composition": map[string]any{
			"locations": []string{"loopback"}, "n_bft_hosts": 0,
			"n_singular_hosts": 0, "n_dense_hosts": 0,
			"dense_pool_density": 1, "with_proxy": false,
			"with_explorer": true, "with_chaindb_server": true,
			"topology": "uni-circle", "n_hosts": 0, "n_pools": 0,
			"n_singular_pools": 0, "n_dense_pools": 0, "n_pool_hosts": 0,
		},
		"chaindb": map[string]any{
			"mainnet_chunks": map[string]any{
				"chaindb_server": reference.ChainDBServer.MainnetChunk,
				"explorer":       reference.Explorer.MainnetChunk,
			},
			"ledger_snapshot": map[string]any{
				"chaindb_server": reference.ChainDBServer.LedgerSnapshotSlot,
				"explorer":       reference.Explorer.LedgerSnapshotSlot,
			},
		},
		"genesis": map[string]any{
			"slot_duration": 1, "epoch_length": 432_000,
			"active_slots_coeff": 0.05, "parameter_k": 2_160,
			"utxo_keys": 1, "per_pool_balance": 0, "pool_coin": 0,
			"funds_balance": 10_000_000_000_000,
			"utxo":          0, "dreps": 0,
		},
		"derived": map[string]any{
			"delegators_effective": 0, "utxo_stuffed": 0,
			"supply_delegated": 0, "supply_total": 10_000_000_000_000,
			"genesis_future_offset": 40,
			"shutdown_time":         reference.ShutdownOnSlotSynced,
		},
		"tracer": map[string]any{
			"ekg": false, "withresources": false, "timeseries": false,
		},
		"workloads": []any{},
		"node": map[string]any{
			"utxo_lsmt": false, "ssd_directory": nil, "tracer": false,
			"tracing_backend":    "trace-dispatcher",
			"rts_flags_override": []string{}, "heap_limit": nil,
			"shutdown_on_slot_synced":    reference.ShutdownOnSlotSynced,
			"shutdown_on_block_synced":   nil,
			"snapshot_interval_override": nil,
			"slot_offset_override":       nil,
			"verbatim":                   map[string]any{"EnableP2P": true},
		},
	}
	raw, err := json.Marshal(resolved)
	require.NoError(t, err)
	root := t.TempDir()
	resolvedPath := filepath.Join(root, "resolved.json")
	require.NoError(t, os.WriteFile(resolvedPath, raw, 0o600))
	digest, err := experiment.FileSHA256(resolvedPath)
	require.NoError(t, err)
	shutdownNS := int64(reference.ShutdownOnSlotSynced) * int64(time.Second)
	inputs := map[string]experiment.IOProfileInput{}
	for _, name := range []string{
		"resolved-profile", "genesis", "protocol-parameters", "topology",
		"dataset", "generator", "filters", "snapshot-policy",
		"node-configuration",
	} {
		inputs[name] = experiment.IOProfileInput{
			Disposition: "not-applicable",
			Reason:      "the prepared ChainSync lifecycle does not consume this standalone input",
		}
	}
	inputs["resolved-profile"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: resolvedPath, SHA256: digest,
	}
	profile := &experiment.IOProfileResolution{
		SourceRevision: experiment.IOProfileSourceRevision,
		Name:           "chainsync-early-byron-notracer", Family: "profilesChainsync",
		Scenario: "chainsync", EnableP2P: true,
		PopulationIdentity: experiment.IOProfilePopulationDefined,
		MeasurementNS:      shutdownNS,
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: int64(time.Second), EpochLength: 432_000,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 2_160,
			UTxOKeys: 1, FundsBalance: 10_000_000_000_000,
			TotalSupply:    10_000_000_000_000,
			FutureOffsetNS: int64(40 * time.Second),
		},
		Topology: experiment.IOProfileTopology{
			Locations: []string{"loopback"}, Kind: "uni-circle",
			DensePoolDensity: 1, WithExplorer: true, WithChainDBServer: true,
		},
		ChainSync: &reference,
		Lifecycle: experiment.IOProfileLifecycle{
			ShutdownOnSlotSynced: &reference.ShutdownOnSlotSynced,
			ShutdownTimeNS:       &shutdownNS,
		},
		Inputs: inputs,
		ArtifactRevisions: map[string]string{
			"cardano-node": experiment.IOProfileSourceRevision,
		},
		Tracer:    &experiment.IOProfileTracer{},
		Workloads: []experiment.IOProfileWorkload{},
		ReferenceNode: experiment.IOProfileReferenceNode{
			TracingBackend: "trace-dispatcher", RTSFlagsOverride: []string{},
		},
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"explorer": {
				StorageBackend:        experiment.IOProfileDingoCoreStorage,
				RuntimeOptions:        []string{},
				TracingMode:           experiment.IOProfileDingoTracingDisabled,
				SnapshotPolicy:        experiment.IOProfileSnapshotsScheduled,
				SnapshotIntervalSlots: 4_230, SnapshotOffsetSlots: 1_000,
				SnapshotRetention: 2,
			},
		},
	}
	artifact := filepath.Join(root, "trial")
	executable := filepath.Join(root, "dingo")
	require.NoError(t, os.WriteFile(executable, []byte("dingo"), 0o700))
	executableDigest, err := experiment.FileSHA256(executable)
	require.NoError(t, err)
	node := func(name, role string, port int) ExperimentNode {
		return ExperimentNode{
			Process: experiment.ProcessSpec{
				Name: name, StateDirectory: filepath.Join(artifact, name),
				Executable: executable, SHA256: executableDigest,
				Directory: root, Generation: 1,
				InputFiles: map[string]string{resolvedPath: digest},
				StartGate:  role == experiment.IOProfileChainSyncRoleExplorer,
			},
			Mode: "managed", StatePolicy: "fresh",
			Eligible: role == experiment.IOProfileChainSyncRoleExplorer,
			Endpoint: NodeEndpoint{
				Name: name, Address: "127.0.0.1:" + strconv.Itoa(port),
				IsDingo: true,
			},
			NtC: filepath.Join(artifact, name+".socket"),
		}
	}
	return NetworkExperiment{
		Version: 1, ID: "chainsync", ArtifactDirectory: artifact,
		NetworkMagic: mainnetNetworkMagic, MeasurementNS: shutdownNS,
		ReadinessNS: int64(time.Second), DrainNS: int64(time.Second),
		HostCachePolicy: "uncontrolled", Workload: "chainsync",
		Nodes: []ExperimentNode{
			node("server", experiment.IOProfileChainSyncRoleChainDBServer, 1),
			node("explorer", experiment.IOProfileChainSyncRoleExplorer, 2),
		},
		IOProfile: profile,
		ChainSyncPrepared: &ChainSyncPreparedPlan{
			ChainDBServer: "server", Explorer: "explorer",
		},
	}
}

func certifiedPrefixFromIdentity(
	id mithrilidentity.Prefix,
) *mithril.CertifiedImmutablePrefix {
	hash, _ := hex.DecodeString(id.Tip.Hash)
	return &mithril.CertifiedImmutablePrefix{
		Artifact: mithril.SelectedArtifact{
			Backend: id.Artifact.Backend, Network: id.Artifact.Network,
			Digest: id.Artifact.Digest,
			Beacon: mithril.Beacon{
				Epoch:               id.Artifact.Epoch,
				ImmutableFileNumber: id.Artifact.LastImmutable,
			},
			CertificateHash: id.Artifact.CertificateHash,
		},
		MerkleRoot: id.MerkleRoot, LastImmutable: id.LastImmutable,
		Tip:     ocommon.NewPoint(id.Tip.Slot, hash),
		Digests: map[string]string{},
	}
}

func successfulChainSyncDeps(
	t *testing.T,
	p NetworkExperiment,
	events *[]string,
) chainSyncDeps {
	t.Helper()
	byChunk := map[uint64]*mithril.CertifiedImmutablePrefix{
		p.IOProfile.ChainSync.ChainDBServer.MainnetChunk: certifiedPrefixFromIdentity(
			p.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix,
		),
		p.IOProfile.ChainSync.Explorer.MainnetChunk: certifiedPrefixFromIdentity(
			p.IOProfile.ChainSync.Explorer.CertifiedPrefix,
		),
	}
	states := newChainSyncStateOwner(
		p.ArtifactDirectory,
		func(path string) error {
			*events = append(*events, "remove:"+filepath.Base(path))
			return nil
		},
	)
	policy, err := p.IOProfile.SnapshotPolicy()
	require.NoError(t, err)
	slots, err := chainSyncSnapshotSlots(
		policy,
		p.IOProfile.ChainSync.Explorer.CertifiedPrefix.Tip.Slot,
		p.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Tip.Slot,
	)
	require.NoError(t, err)
	snapshotsDone := make(chan struct{})
	deletedSnapshots := 0
	return chainSyncDeps{
		states: states,
		prepareState: func(path string) error {
			require.ElementsMatch(t, []string{
				p.Nodes[0].Process.StateDirectory,
				p.Nodes[1].Process.StateDirectory,
			}, states.paths)
			*events = append(*events, "prepare:"+filepath.Base(path))
			return nil
		},
		loadConfig: func(n ExperimentNode, _ chainSyncTopologyExpectation) (*config.Config, error) {
			*events = append(*events, "config:"+n.Process.Name)
			cfg := &config.Config{
				Network: "mainnet", NetworkMagic: mainnetNetworkMagic,
				DatabasePath: n.Process.StateDirectory,
				Mithril: config.MithrilConfig{
					PinnedDigest:       p.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Artifact.Digest,
					VerifyCertificates: true,
				},
			}
			cfg.Plugins.Storage.Blob.Provider = "badger"
			cfg.Plugins.Storage.Metadata.Provider = "sqlite"
			if n.Process.Name == p.ChainSyncPrepared.Explorer {
				cfg.BarkPort = 3333
				cfg.DatabaseLifecycle.SnapshotDir = filepath.Join(
					p.ArtifactDirectory,
					"snapshots",
				)
			}
			return cfg, nil
		},
		resolve: func(_ context.Context, _ mithril.BootstrapConfig, chunk uint64) (*mithril.CertifiedImmutablePrefix, error) {
			*events = append(*events, "resolve")
			return byChunk[chunk], nil
		},
		materialize: func(context.Context, mithril.BootstrapConfig, *mithril.CertifiedImmutablePrefix) (chainSyncMaterialization, error) {
			*events = append(*events, "materialize")
			return &fakeChainSyncMaterialization{events: events}, nil
		},
		replay: func(_ context.Context, cfg *config.Config, _ *immutable.ImmutableDb, _ ocommon.Point) error {
			*events = append(*events, "replay:"+filepath.Base(cfg.DatabasePath))
			return nil
		},
		start: func(_ context.Context, n ExperimentNode) (chainSyncProcess, error) {
			require.Equal(t, "server", n.Process.Name)
			require.False(t, n.Process.StartGate)
			*events = append(*events, "start:"+n.Process.Name)
			return &fakeChainSyncProcess{
				name:   n.Process.Name,
				events: events,
			}, nil
		},
		startGated: func(_ context.Context, n ExperimentNode) (chainSyncProcess, error) {
			require.Equal(t, "explorer", n.Process.Name)
			require.True(t, n.Process.StartGate)
			*events = append(*events, "start:"+n.Process.Name)
			return &fakeChainSyncProcess{
				name:   n.Process.Name,
				events: events,
			}, nil
		},
		waitPoint: func(ctx context.Context, n ExperimentNode, _ chainSyncProcess, point ocommon.Point) (chainSyncPointObservation, error) {
			*events = append(*events, "point:"+n.Process.Name)
			if n.Process.Name == p.ChainSyncPrepared.Explorer {
				select {
				case <-snapshotsDone:
				case <-ctx.Done():
					return chainSyncPointObservation{}, context.Cause(ctx)
				}
			}
			observed := chainSyncObservedPoint(point)
			return chainSyncPointObservation{NtN: observed, NtC: observed}, nil
		},
		waitSlot: func(_ context.Context, _ ExperimentNode, _ chainSyncProcess, slot uint64) (mithrilidentity.Point, error) {
			return mithrilidentity.Point{
				Slot: slot,
				Hash: strings.Repeat("a", 64),
			}, nil
		},
		snapshot: func(_ context.Context, _ ExperimentNode, _ chainSyncProcess, _ *config.Config, slot uint64, _ mithrilidentity.Point) (string, error) {
			return fmt.Sprintf("snapshot-%d", slot), nil
		},
		deleteSnapshot: func(context.Context, ExperimentNode, chainSyncProcess, *config.Config, string) error {
			deletedSnapshots++
			if deletedSnapshots == len(slots)-int(policy.Retention) {
				close(snapshotsDone)
			}
			return nil
		},
		record:      func(kind string, _ any) error { *events = append(*events, kind); return nil },
		evidence:    &fakeChainSyncEvidence{events: events},
		now:         time.Now,
		snapshotNow: time.Now,
	}
}

func requireEventBefore(t *testing.T, events []string, first, second string) {
	t.Helper()
	firstIndex := slices.Index(events, first)
	secondIndex := slices.Index(events, second)
	require.NotEqual(t, -1, firstIndex, "missing event %q", first)
	require.NotEqual(t, -1, secondIndex, "missing event %q", second)
	require.Less(t, firstIndex, secondIndex)
}

func TestPreparedChainSyncLifecycleOrdersBarriersAndCleanup(t *testing.T) {
	t.Parallel()
	p := preparedChainSyncPlan(t)
	var events []string
	err := runPreparedChainSyncExperiment(
		t, t.Context(), p, successfulChainSyncDeps(t, p, &events),
	)
	require.NoError(t, err)
	requireEventBefore(t, events, "replay:server", "start:server")
	requireEventBefore(t, events, "replay:explorer", "start:server")
	requireEventBefore(t, events, "materialization-close", "start:server")
	requireEventBefore(t, events, "point:server", "start:explorer")
	requireEventBefore(t, events, "start:server", "baseline:server")
	requireEventBefore(t, events, "baseline:server", "point:server")
	requireEventBefore(t, events, "start:explorer", "trial.measurement.start")
	requireEventBefore(t, events, "start:explorer", "baseline:explorer")
	requireEventBefore(t, events, "baseline:explorer", "trial.ready")
	requireEventBefore(t, events, "trial.ready", "trial.measurement.start")
	requireEventBefore(
		t,
		events,
		"trial.measurement.start",
		"gate-release:explorer",
	)
	requireEventBefore(t, events, "gate-release:explorer", "point:explorer")
	requireEventBefore(
		t,
		events,
		"point:explorer",
		"trial.measurement.chainsync_prepared",
	)
	requireEventBefore(
		t,
		events,
		"trial.measurement.chainsync_prepared",
		"trial.measurement.end",
	)
	requireEventBefore(t, events, "trial.measurement.end", "evidence-finish")
	requireEventBefore(t, events, "evidence-finish", "stop:explorer")
	materializationCloses := 0
	for _, event := range events {
		if event == "materialization-close" {
			materializationCloses++
		}
	}
	require.Equal(t, 1, materializationCloses)
	assert.Equal(
		t,
		[]string{
			"stop:explorer",
			"stop:server",
			"remove:explorer",
			"remove:server",
		},
		events[len(events)-4:],
	)
}

func TestPreparedChainSyncCompletionUsesTargetObservationTime(t *testing.T) {
	t.Parallel()
	p := preparedChainSyncPlan(t)
	var events []string
	deps := successfulChainSyncDeps(t, p, &events)
	start := time.Now().UTC()
	completedAt := start.Add(16 * time.Second)
	targetObservedAt := start.Add(17 * time.Second)
	snapshotStamped := make(chan struct{})
	releaseOutcome := make(chan struct{})
	originalWaitPoint := deps.waitPoint
	deps.waitPoint = func(
		ctx context.Context,
		n ExperimentNode,
		process chainSyncProcess,
		point ocommon.Point,
	) (chainSyncPointObservation, error) {
		observed, err := originalWaitPoint(ctx, n, process, point)
		if err == nil && n.Process.Name == p.ChainSyncPrepared.Explorer {
			<-snapshotStamped
		}
		return observed, err
	}
	deps.snapshotNow = func() time.Time {
		close(snapshotStamped)
		return completedAt
	}
	deps.publishSnapshotOutcome = func() { <-releaseOutcome }
	call := 0
	deps.now = func() time.Time {
		call++
		if call == 1 {
			return start
		}
		close(releaseOutcome)
		return targetObservedAt
	}
	evidence := &targetTimeChainSyncEvidence{chainSyncEvidence: deps.evidence}
	deps.evidence = evidence
	require.NoError(t, runPreparedChainSyncExperiment(t, t.Context(), p, deps))
	require.Equal(t, targetObservedAt, evidence.end)
	require.Equal(t, 2, call)
}

func TestPreparedChainSyncRejectsSnapshotCompletionAfterTarget(
	t *testing.T,
) {
	t.Parallel()
	p := preparedChainSyncPlan(t)
	var events []string
	deps := successfulChainSyncDeps(t, p, &events)
	policy, err := p.IOProfile.SnapshotPolicy()
	require.NoError(t, err)
	slots, err := chainSyncSnapshotSlots(
		policy,
		p.IOProfile.ChainSync.Explorer.CertifiedPrefix.Tip.Slot,
		p.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Tip.Slot,
	)
	require.NoError(t, err)
	finalSnapshotStarted := make(chan struct{})
	deps.snapshot = func(
		ctx context.Context,
		_ ExperimentNode,
		_ chainSyncProcess,
		_ *config.Config,
		slot uint64,
		_ mithrilidentity.Point,
	) (string, error) {
		if slot != slots[len(slots)-1] {
			return fmt.Sprintf("snapshot-%d", slot), nil
		}
		close(finalSnapshotStarted)
		<-ctx.Done()
		return "", context.Cause(ctx)
	}
	deps.waitPoint = func(
		_ context.Context,
		n ExperimentNode,
		_ chainSyncProcess,
		point ocommon.Point,
	) (chainSyncPointObservation, error) {
		if n.Process.Name == p.ChainSyncPrepared.Explorer {
			<-finalSnapshotStarted
		}
		observed := chainSyncObservedPoint(point)
		return chainSyncPointObservation{NtN: observed, NtC: observed}, nil
	}
	start := time.Now().UTC()
	targetObservedAt := start.Add(17 * time.Second)
	times := []time.Time{start, targetObservedAt}
	deps.now = func() time.Time {
		value := times[0]
		times = times[1:]
		return value
	}
	deps.snapshotNow = func() time.Time {
		return targetObservedAt.Add(time.Second)
	}
	err = runPreparedChainSyncExperiment(t, t.Context(), p, deps)
	require.ErrorContains(
		t,
		err,
		"snapshots did not complete before target observation",
	)
	require.Empty(t, times)
	require.NotContains(t, events, "trial.measurement.chainsync_prepared")
}

func TestPreparedChainSyncSnapshotSchedulePinsProfileBoundaries(t *testing.T) {
	t.Parallel()
	policy := experiment.IOProfileSnapshotPolicy{
		Mode:          experiment.IOProfileSnapshotsScheduled,
		IntervalSlots: 4_230,
		OffsetSlots:   1_000,
		Retention:     2,
	}
	tests := []struct {
		name        string
		profile     string
		count       int
		first, last uint64
	}{
		{
			name: "Byron", profile: "chainsync-early-byron-notracer",
			count: 51, first: 22_150, last: 233_650,
		},
		{
			name: "Alonzo", profile: "chainsync-early-alonzo-notracer",
			count: 5, first: 38_883_160, last: 38_900_080,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var reference *experiment.IOProfileChainSyncReference
			for _, entry := range experiment.IOProfileCatalog() {
				if entry.Name == test.profile {
					reference = entry.ChainSyncReference
					break
				}
			}
			require.NotNil(t, reference)
			slots, err := chainSyncSnapshotSlots(
				policy,
				reference.Explorer.CertifiedPrefix.Tip.Slot,
				reference.ChainDBServer.CertifiedPrefix.Tip.Slot,
			)
			require.NoError(t, err)
			require.Len(t, slots, test.count)
			require.Equal(t, test.first, slots[0])
			require.Equal(t, test.last, slots[len(slots)-1])
			require.Greater(
				t, slots[0], reference.Explorer.CertifiedPrefix.Tip.Slot,
			)
			require.LessOrEqual(
				t, slots[len(slots)-1],
				reference.ChainDBServer.CertifiedPrefix.Tip.Slot,
			)
		})
	}
}

func TestPreparedChainSyncSnapshotsExecuteAndRetainExactlyTwo(t *testing.T) {
	t.Parallel()
	p := preparedChainSyncPlan(t)
	node := p.Nodes[1]
	process := &fakeChainSyncProcess{
		name:   node.Process.Name,
		events: &[]string{},
	}
	var waited []uint64
	var captured []uint64
	var deleted []string
	deps := chainSyncDeps{
		waitSlot: func(_ context.Context, _ ExperimentNode, _ chainSyncProcess, slot uint64) (mithrilidentity.Point, error) {
			waited = append(waited, slot)
			return mithrilidentity.Point{Slot: slot}, nil
		},
		snapshot: func(_ context.Context, _ ExperimentNode, _ chainSyncProcess, _ *config.Config, slot uint64, observed mithrilidentity.Point) (string, error) {
			require.Equal(t, slot, observed.Slot)
			captured = append(captured, slot)
			return fmt.Sprintf("snapshot-%d", slot), nil
		},
		deleteSnapshot: func(_ context.Context, _ ExperimentNode, _ chainSyncProcess, _ *config.Config, id string) error {
			deleted = append(deleted, id)
			return nil
		},
	}
	require.NoError(t, runPreparedChainSyncSnapshots(
		t.Context(), p, node, process, &config.Config{}, 999, 9_460, deps,
	))
	require.Equal(t, []uint64{1_000, 5_230, 9_460}, waited)
	require.Equal(t, waited, captured)
	require.Equal(t, []string{"snapshot-1000"}, deleted)
}

func TestPreparedChainSyncSnapshotScheduleRejectsBoundaries(t *testing.T) {
	t.Parallel()
	policy := experiment.IOProfileSnapshotPolicy{
		Mode:          experiment.IOProfileSnapshotsScheduled,
		IntervalSlots: 4_230,
		OffsetSlots:   1_000,
		Retention:     2,
	}
	_, err := chainSyncSnapshotSlots(policy, 1_000, 1_000)
	require.ErrorContains(t, err, "window is empty")
	_, err = chainSyncSnapshotSlots(policy, 1_001, 5_229)
	require.ErrorContains(t, err, "does not intersect")
}

func TestPreparedChainSyncSnapshotRuntimeIsExactAndIsolated(t *testing.T) {
	t.Parallel()
	valid := func(t *testing.T) (NetworkExperiment, *config.Config, *config.Config) {
		t.Helper()
		p := preparedChainSyncPlan(t)
		server := &config.Config{}
		explorer := &config.Config{BarkPort: 3_333}
		explorer.Plugins.Storage.Blob.Provider = "badger"
		explorer.Plugins.Storage.Metadata.Provider = "sqlite"
		explorer.DatabaseLifecycle.SnapshotDir = filepath.Join(
			p.ArtifactDirectory, "snapshots",
		)
		return p, server, explorer
	}
	p, server, explorer := valid(t)
	require.NoError(t, validateChainSyncSnapshotRuntime(p, server, explorer))
	for _, host := range []string{"0.0.0.0", "::"} {
		p, server, explorer := valid(t)
		explorer.BarkHost = host
		require.NoError(t, validateChainSyncSnapshotRuntime(p, server, explorer))
		require.Equal(t, host, explorer.BarkHost)
	}
	for _, test := range []struct {
		name   string
		mutate func(*NetworkExperiment, *config.Config, *config.Config)
		want   string
	}{
		{
			name: "support server",
			mutate: func(_ *NetworkExperiment, server, _ *config.Config) {
				server.BarkPort = 3_333
			},
			want: "support server must not expose",
		},
		{
			name: "missing explorer service",
			mutate: func(_ *NetworkExperiment, _, explorer *config.Config) {
				explorer.BarkPort = 0
			},
			want: "explorer lacks its manual snapshot lifecycle",
		},
		{
			name: "remote service",
			mutate: func(_ *NetworkExperiment, _, explorer *config.Config) {
				explorer.BarkHost = "192.0.2.1"
			},
			want: "not locally reachable",
		},
		{
			name: "runtime storage provider",
			mutate: func(_ *NetworkExperiment, _, explorer *config.Config) {
				explorer.Plugins.Storage.Blob.Provider = "memory"
			},
			want: "measured-node settings differ from runtime",
		},
		{
			name: "declared tracing mode",
			mutate: func(p *NetworkExperiment, _, _ *config.Config) {
				settings := p.IOProfile.NodeSettings[p.ChainSyncPrepared.Explorer]
				settings.TracingMode = "structured"
				p.IOProfile.NodeSettings[p.ChainSyncPrepared.Explorer] = settings
			},
			want: "measured-node settings differ from runtime",
		},
		{
			name: "automatic snapshots",
			mutate: func(_ *NetworkExperiment, _, explorer *config.Config) {
				explorer.DatabaseLifecycle.SnapshotEnabled = true
			},
			want: "controller-scheduled and local",
		},
		{
			name: "runtime retention",
			mutate: func(_ *NetworkExperiment, _, explorer *config.Config) {
				explorer.DatabaseLifecycle.SnapshotRetention = 2
			},
			want: "controller-scheduled and local",
		},
		{
			name: "outside artifacts",
			mutate: func(_ *NetworkExperiment, _, explorer *config.Config) {
				explorer.DatabaseLifecycle.SnapshotDir = filepath.Join(
					filepath.Dir(explorer.DatabaseLifecycle.SnapshotDir),
					"..", "outside",
				)
			},
			want: "outside its artifact directory",
		},
		{
			name: "overlapping state",
			mutate: func(p *NetworkExperiment, _, explorer *config.Config) {
				explorer.DatabaseLifecycle.SnapshotDir =
					p.Nodes[1].Process.StateDirectory
			},
			want: "overlaps daemon state",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p, server, explorer := valid(t)
			test.mutate(&p, server, explorer)
			require.ErrorContains(
				t,
				validateChainSyncSnapshotRuntime(p, server, explorer),
				test.want,
			)
		})
	}
}

func TestPreparedChainSyncDatabaseAddressPreservesWildcardListener(
	t *testing.T,
) {
	t.Parallel()
	for _, test := range []struct {
		host string
		want string
	}{
		{"", "127.0.0.1:3333"},
		{"127.0.0.1", "127.0.0.1:3333"},
		{"::1", "[::1]:3333"},
		{"0.0.0.0", "127.0.0.1:3333"},
		{"::", "[::1]:3333"},
	} {
		t.Run(test.host, func(t *testing.T) {
			t.Parallel()
			cfg := &config.Config{BarkHost: test.host, BarkPort: 3333}
			address, err := preparedChainSyncDatabaseAddress(cfg)
			require.NoError(t, err)
			require.Equal(t, test.want, address)
			require.Equal(t, test.host, cfg.BarkHost)
		})
	}
}

func TestPreparedChainSyncDeletionRequiresPayloadAbsence(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	id := "snapshot-1"
	require.NoError(t, os.Mkdir(filepath.Join(root, id), 0o700))
	require.ErrorContains(
		t,
		confirmPreparedChainSyncSnapshotDeleted(root, id),
		"still present",
	)
	require.NoError(t, os.Remove(filepath.Join(root, id)))
	require.NoError(t, confirmPreparedChainSyncSnapshotDeleted(root, id))
	require.NoError(t, os.Symlink("missing-target", filepath.Join(root, id)))
	require.ErrorContains(
		t,
		confirmPreparedChainSyncSnapshotDeleted(root, id),
		"still present",
	)
	require.Error(t, confirmPreparedChainSyncSnapshotDeleted(root, "../escape"))
}

func TestPreparedChainSyncEvidenceSealsOrderedCollectorLifecycle(
	t *testing.T,
) {
	t.Parallel()
	directory := t.TempDir()
	journal, file, err := experiment.OpenJournal(
		filepath.Join(directory, "execution.jsonl"),
	)
	require.NoError(t, err)
	ctx, fail := context.WithCancelCause(t.Context())
	defer fail(nil)
	plan := preparedChainSyncPlan(t)
	plan.ArtifactDirectory = directory
	plan.ReadinessNS = int64(5 * time.Second)
	plan.MeasurementNS = int64(5 * time.Second)
	evidence := newPreparedChainSyncEvidence(
		ctx,
		fail,
		plan,
		journal,
	)
	require.NoError(t, evidence.Prepare())
	start := time.Now()
	require.NoError(t, evidence.Start(start, 5*time.Second))
	end := time.Now()
	for !end.After(start) {
		end = time.Now()
	}
	target := mithrilidentity.Point{
		Slot: 42, Hash: strings.Repeat("a", 64),
	}
	observed := chainSyncPointObservation{NtN: target, NtC: target}
	mismatch := observed
	mismatch.NtC.Hash = strings.Repeat("b", 64)
	require.ErrorContains(t, evidence.End(
		start,
		end,
		5*time.Second,
		target,
		mismatch,
	), "observations differ")
	require.NoError(t, evidence.End(
		start,
		end,
		5*time.Second,
		target,
		observed,
	))
	require.NoError(t, evidence.Finish())
	require.NoError(t, evidence.Finish())
	require.NoError(t, experiment.FinishRecording(
		journal,
		file,
		directory,
		nil,
		nil,
	))
	var events []string
	var declaration NetworkExperiment
	var completion struct {
		Target      mithrilidentity.Point `json:"target"`
		NtNObserved mithrilidentity.Point `json:"ntn_observed"`
		NtCObserved mithrilidentity.Point `json:"ntc_observed"`
	}
	require.NoError(t, experiment.ReadCompletedTrial(
		directory,
		func(record experiment.Record) error {
			events = append(events, record.Kind)
			if record.Kind == "trial.preparation" {
				return json.Unmarshal(record.Data, &declaration)
			}
			if record.Kind == "trial.measurement.chainsync_prepared" {
				return json.Unmarshal(record.Data, &completion)
			}
			return nil
		},
	))
	require.NotNil(t, declaration.IOProfile)
	require.Equal(t, target, completion.Target)
	require.Equal(t, target, completion.NtNObserved)
	require.Equal(t, target, completion.NtCObserved)
	requireEventBefore(
		t,
		events,
		"resource.sample",
		"trial.measurement.start",
	)
	requireEventBefore(
		t,
		events,
		"trial.measurement.start",
		"trial.measurement.chainsync_prepared",
	)
	requireEventBefore(
		t,
		events,
		"trial.measurement.chainsync_prepared",
		"trial.measurement.end",
	)
	requireEventBefore(
		t,
		events,
		"trial.measurement.end",
		"resource.sampler.final",
	)
	requireEventBefore(
		t,
		events,
		"resource.sampler.final",
		"host.clock.final",
	)
}

func TestPreparedChainSyncLifecycleFailsClosedAndCleansUp(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		mutate func(*chainSyncDeps)
		want   string
	}{
		{
			name: "preparation", want: "preparing ChainSync server state",
			mutate: func(d *chainSyncDeps) { d.prepareState = func(string) error { return errors.New("prepare") } },
		},
		{
			name: "explorer preparation", want: "preparing ChainSync explorer state",
			mutate: func(d *chainSyncDeps) {
				d.prepareState = func(path string) error {
					if filepath.Base(path) == "explorer" {
						return errors.New("prepare")
					}
					return nil
				}
			},
		},
		{
			name: "configuration", want: "loading ChainSync server runtime configuration",
			mutate: func(d *chainSyncDeps) {
				d.loadConfig = func(ExperimentNode, chainSyncTopologyExpectation) (*config.Config, error) {
					return nil, errors.New("config")
				}
			},
		},
		{
			name: "resolution", want: "resolving ChainSync server prefix",
			mutate: func(d *chainSyncDeps) {
				d.resolve = func(context.Context, mithril.BootstrapConfig, uint64) (*mithril.CertifiedImmutablePrefix, error) {
					return nil, errors.New("resolve")
				}
			},
		},
		{
			name: "materialization", want: "materializing ChainSync server prefix",
			mutate: func(d *chainSyncDeps) {
				d.materialize = func(context.Context, mithril.BootstrapConfig, *mithril.CertifiedImmutablePrefix) (chainSyncMaterialization, error) {
					return nil, errors.New("materialize")
				}
			},
		},
		{
			name: "replay", want: "replaying ChainSync server state",
			mutate: func(d *chainSyncDeps) {
				d.replay = func(context.Context, *config.Config, *immutable.ImmutableDb, ocommon.Point) error {
					return errors.New("replay")
				}
			},
		},
		{
			name: "materialization close", want: "closing prepared ChainSync prefix",
			mutate: func(d *chainSyncDeps) {
				original := d.materialize
				d.materialize = func(ctx context.Context, cfg mithril.BootstrapConfig, prefix *mithril.CertifiedImmutablePrefix) (chainSyncMaterialization, error) {
					materialized, err := original(ctx, cfg, prefix)
					return failingCloseMaterialization{materialized}, err
				}
			},
		},
		{
			name: "server start", want: "starting ChainSync server",
			mutate: func(d *chainSyncDeps) {
				d.start = func(context.Context, ExperimentNode) (chainSyncProcess, error) { return nil, errors.New("start") }
			},
		},
		{
			name: "explorer start", want: "starting ChainSync explorer",
			mutate: func(d *chainSyncDeps) {
				d.startGated = func(context.Context, ExperimentNode) (chainSyncProcess, error) {
					return nil, errors.New("start")
				}
			},
		},
		{
			name: "measurement boundary", want: "measurement boundary",
			mutate: func(d *chainSyncDeps) {
				d.evidence = failingStartChainSyncEvidence{d.evidence}
			},
		},
		{
			name: "point mismatch", want: "waiting for ChainSync explorer completion",
			mutate: func(d *chainSyncDeps) {
				d.waitPoint = func(_ context.Context, n ExperimentNode, _ chainSyncProcess, _ ocommon.Point) (chainSyncPointObservation, error) {
					if n.Process.Name == "explorer" {
						return chainSyncPointObservation{}, errors.New("exact point mismatch")
					}
					return chainSyncPointObservation{}, nil
				}
			},
		},
		{
			name: "snapshot failure", want: "running prepared ChainSync snapshots",
			mutate: func(d *chainSyncDeps) {
				d.snapshot = func(context.Context, ExperimentNode, chainSyncProcess, *config.Config, uint64, mithrilidentity.Point) (string, error) {
					return "", errors.New("snapshot")
				}
			},
		},
		{
			name: "early exit", want: "starting ChainSync server",
			mutate: func(d *chainSyncDeps) {
				d.waitPoint = func(context.Context, ExperimentNode, chainSyncProcess, ocommon.Point) (chainSyncPointObservation, error) {
					return chainSyncPointObservation{}, errors.New("process exited before readiness")
				}
			},
		},
		{
			name: "cancel", want: "context canceled",
			mutate: func(d *chainSyncDeps) {
				d.waitPoint = func(ctx context.Context, _ ExperimentNode, _ chainSyncProcess, _ ocommon.Point) (chainSyncPointObservation, error) {
					<-ctx.Done()
					return chainSyncPointObservation{}, context.Cause(ctx)
				}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p := preparedChainSyncPlan(t)
			var events []string
			deps := successfulChainSyncDeps(t, p, &events)
			test.mutate(&deps)
			ctx := t.Context()
			var cancel context.CancelFunc
			if test.name == "cancel" {
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			err := runPreparedChainSyncExperiment(t, ctx, p, deps)
			require.ErrorContains(t, err, test.want)
			require.Equal(t, "remove:explorer", events[len(events)-2])
			require.Equal(t, "remove:server", events[len(events)-1])
		})
	}
}

func TestPreparedChainSyncCleanupContinuesAfterErrors(t *testing.T) {
	t.Parallel()
	p := preparedChainSyncPlan(t)
	var events []string
	deps := successfulChainSyncDeps(t, p, &events)
	deps.start = func(_ context.Context, n ExperimentNode) (chainSyncProcess, error) {
		events = append(events, "start:"+n.Process.Name)
		return failingStopChainSyncProcess{&fakeChainSyncProcess{
			name: n.Process.Name, events: &events,
		}}, nil
	}
	deps.startGated = deps.start
	deps.states.remove = func(path string) error {
		events = append(events, "remove:"+filepath.Base(path))
		return errors.New("remove")
	}

	err := runPreparedChainSyncExperiment(t, t.Context(), p, deps)
	require.ErrorContains(t, err, "stop")
	require.ErrorContains(t, err, "remove")
	require.Equal(
		t,
		[]string{
			"stop:explorer",
			"stop:server",
			"remove:explorer",
			"remove:server",
		},
		events[len(events)-4:],
	)
}

func TestPreparedChainSyncRequiresPreparedPlan(t *testing.T) {
	t.Parallel()
	p := preparedChainSyncPlan(t)
	p.ChainSyncPrepared = nil
	p.StabilityBlocks = 1
	p.BodyQueueCapacity = 1
	require.EqualError(
		t,
		p.Validate(),
		"IO ChainSync execution is unavailable: "+
			experiment.IOProfileChainSyncExecutionBlocker,
	)
}

func TestPreparedChainSyncRejectsUnexecutedDeclarations(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*NetworkExperiment)
		want   string
	}{
		{
			"utc",
			func(p *NetworkExperiment) { p.RequireUTC = true; p.ClockUncertaintyNS = 1 },
			"generic workload lifecycle",
		},
		{
			"clock",
			func(p *NetworkExperiment) { p.ClockUncertaintyNS = 1 },
			"generic workload lifecycle",
		},
		{
			"stability",
			func(p *NetworkExperiment) { p.StabilityBlocks = 1 },
			"generic workload lifecycle",
		},
		{
			"body queue",
			func(p *NetworkExperiment) { p.BodyQueueCapacity = 1 },
			"generic workload lifecycle",
		},
		{
			"initial utxo",
			func(p *NetworkExperiment) { p.MinimumInitialUTxOEntries = 1 },
			"generic workload lifecycle",
		},
		{
			"delegators",
			func(p *NetworkExperiment) { p.GeneratedStakeDelegators = 1 },
			"generic workload lifecycle",
		},
		{
			"new blocks",
			func(p *NetworkExperiment) { p.MinimumNewBlocks = 1 },
			"generic workload lifecycle",
		},
		{
			"epochs",
			func(p *NetworkExperiment) { p.MinimumEpochTransitions = 1 },
			"generic workload lifecycle",
		},
		{
			"profile name",
			func(p *NetworkExperiment) { p.Nodes[0].ProfileName = "server" },
			"exact Dingo role",
		},
		{
			"endpoint role",
			func(p *NetworkExperiment) { p.Nodes[0].Endpoint.Role = "relay" },
			"exact Dingo role",
		},
		{
			"container",
			func(p *NetworkExperiment) { p.Nodes[0].Endpoint.Container = "server" },
			"exact Dingo role",
		},
		{
			"native",
			func(p *NetworkExperiment) { p.Nodes[0].RequireNative = true },
			"exact Dingo role",
		},
		{
			"required point",
			func(p *NetworkExperiment) { p.Nodes[0].RequiredPoint = &experiment.HeaderFact{} },
			"exact Dingo role",
		},
		{
			"mempool",
			func(p *NetworkExperiment) { p.Nodes[0].MempoolSampling = &experiment.MempoolSampling{} },
			"exact Dingo role",
		},
		{
			"runtime",
			func(p *NetworkExperiment) { p.Nodes[0].GoRuntimeSampling = &experiment.GoRuntimeSampling{} },
			"exact Dingo role",
		},
		{"reference tx", func(p *NetworkExperiment) {
			p.Nodes[0].ReferenceTxConfiguration = &experiment.ReferenceTxConfiguration{}
		}, "exact Dingo role"},
		{
			"eventlog",
			func(p *NetworkExperiment) { p.Nodes[0].ReferenceEventLog = &experiment.ReferenceEventLog{} },
			"exact Dingo role",
		},
		{
			"duplicate endpoint",
			func(p *NetworkExperiment) {
				p.Nodes[1].Endpoint.Address = p.Nodes[0].Endpoint.Address
			},
			"endpoints must be distinct",
		},
		{
			"incomplete process",
			func(p *NetworkExperiment) { p.Nodes[0].Process.Executable = "" },
			"validating prepared ChainSync process",
		},
		{
			"p2p",
			func(p *NetworkExperiment) { p.IOProfile.EnableP2P = false },
			"EnableP2P differs",
		},
		{
			"measurement",
			func(p *NetworkExperiment) { p.IOProfile.MeasurementNS++ },
			"duration differs",
		},
		{
			"joint watchdog drift",
			func(p *NetworkExperiment) {
				p.MeasurementNS++
				p.IOProfile.MeasurementNS++
			},
			"source-bound shutdown time",
		},
		{
			"genesis",
			func(p *NetworkExperiment) { p.IOProfile.Genesis.SlotDurationNS++ },
			"genesis geometry differs",
		},
		{
			"generator",
			func(p *NetworkExperiment) { p.IOProfile.Generator.TransactionCount = 1 },
			"zero generator workload",
		},
		{
			"plutus profile",
			func(p *NetworkExperiment) { p.IOProfile.Plutus = &experiment.IOProfilePlutus{} },
			"must not declare a Plutus workload",
		},
		{
			"cluster",
			func(p *NetworkExperiment) { p.IOProfile.Cluster = &experiment.IOProfileDeployment{} },
			"deployment does not apply",
		},
		{
			"tracer",
			func(p *NetworkExperiment) { p.IOProfile.Tracer.EKG = true },
			"tracer settings differ",
		},
		{
			"revisions",
			func(p *NetworkExperiment) { p.IOProfile.ArtifactRevisions = map[string]string{} },
			"lacks artifact revisions",
		},
		{
			"wrong revision",
			func(p *NetworkExperiment) {
				p.IOProfile.ArtifactRevisions["cardano-node"] = "wrong"
			},
			"artifact revision differs from the pinned source",
		},
		{
			"extra revision",
			func(p *NetworkExperiment) {
				p.IOProfile.ArtifactRevisions["unexpected"] = "wrong"
			},
			"artifact revision differs from the pinned source",
		},
		{
			"workloads",
			func(p *NetworkExperiment) {
				p.IOProfile.Workloads = []experiment.IOProfileWorkload{
					{Name: "unexpected"},
				}
			},
			"workload producers entrypoint is empty",
		},
		{
			"node settings",
			func(p *NetworkExperiment) { p.IOProfile.NodeSettings = map[string]experiment.IOProfileNodeSettings{} },
			"lacks effective settings",
		},
		{
			"reference node",
			func(p *NetworkExperiment) { p.IOProfile.ReferenceNode.UTxOLSMT = true },
			"reference node settings differ",
		},
		{
			"generator epochs",
			func(p *NetworkExperiment) { p.IOProfile.Lifecycle.GeneratorEpochs = 1 },
			"lifecycle differs",
		},
		{
			"extra input",
			func(p *NetworkExperiment) { p.IOProfile.Inputs["extra"] = experiment.IOProfileInput{} },
			"input extra has an unknown disposition",
		},
		{
			"wrong input disposition",
			func(p *NetworkExperiment) {
				resolved := p.IOProfile.Inputs["resolved-profile"]
				p.IOProfile.Inputs["topology"] = resolved
			},
			"topology input has the wrong disposition",
		},
		{
			"server measured",
			func(p *NetworkExperiment) { p.Nodes[0].Eligible = true },
			"exact Dingo role",
		},
		{
			"explorer unmeasured",
			func(p *NetworkExperiment) { p.Nodes[1].Eligible = false },
			"exact Dingo role",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p := preparedChainSyncPlan(t)
			test.mutate(&p)
			require.ErrorContains(t, p.Validate(), test.want)
		})
	}
}

func TestChainSyncStateOwnerRegistersAndCleansReverse(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	var removed []string
	owner := newChainSyncStateOwner(root, func(path string) error {
		removed = append(removed, filepath.Base(path))
		return errors.New(filepath.Base(path))
	})
	require.NoError(t, owner.Register(filepath.Join(root, "server")))
	require.NoError(t, owner.Register(filepath.Join(root, "explorer")))
	require.ErrorContains(t, owner.Cleanup(), "server")
	require.Equal(t, []string{"explorer", "server"}, removed)
	require.NoError(t, owner.Cleanup())
	require.Error(t, owner.Register(filepath.Join(root, "..", "outside")))
	require.Error(t, owner.Register("relative"))
}

func TestPreparedChainSyncRejectsOverlappingStateRootsBeforePreparation(
	t *testing.T,
) {
	t.Parallel()
	tests := []struct {
		name  string
		roots func(string) (string, string)
	}{
		{
			name: "equal",
			roots: func(root string) (string, string) {
				state := filepath.Join(root, "state")
				return state, state
			},
		},
		{
			name: "server ancestor",
			roots: func(root string) (string, string) {
				server := filepath.Join(root, "state")
				return server, filepath.Join(server, "explorer")
			},
		},
		{
			name: "explorer ancestor",
			roots: func(root string) (string, string) {
				explorer := filepath.Join(root, "state")
				return filepath.Join(explorer, "server"), explorer
			},
		},
		{
			name: "cleaned ancestor",
			roots: func(root string) (string, string) {
				server := filepath.Join(root, "state")
				return filepath.Join(server, "child", ".."),
					filepath.Join(server, "explorer")
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p := preparedChainSyncPlan(t)
			server, explorer := test.roots(p.ArtifactDirectory)
			p.Nodes[0].Process.StateDirectory = server
			p.Nodes[1].Process.StateDirectory = explorer
			var events []string
			deps := successfulChainSyncDeps(t, p, &events)
			err := runPreparedChainSyncExperiment(
				t, t.Context(), p, deps,
			)
			require.ErrorContains(t, err, "state roots overlap")
			require.Empty(t, events)
		})
	}
}

func TestPreparedChainSyncStateRootContainmentResolvesSymlinks(t *testing.T) {
	t.Parallel()
	p := preparedChainSyncPlan(t)
	realRoot := filepath.Join(p.ArtifactDirectory, "real")
	require.NoError(t, os.MkdirAll(realRoot, 0o700))
	alias := filepath.Join(p.ArtifactDirectory, "alias")
	require.NoError(t, os.Symlink(realRoot, alias))
	p.Nodes[0].Process.StateDirectory = realRoot
	p.Nodes[1].Process.StateDirectory = filepath.Join(alias, "explorer")
	require.ErrorContains(t, p.Validate(), "state roots overlap")
}

func TestPreparedChainSyncAcceptsStateRootSiblingPrefix(t *testing.T) {
	t.Parallel()
	p := preparedChainSyncPlan(t)
	p.Nodes[0].Process.StateDirectory = filepath.Join(
		p.ArtifactDirectory,
		"state",
	)
	p.Nodes[1].Process.StateDirectory = filepath.Join(
		p.ArtifactDirectory,
		"state-backup",
	)
	require.NoError(t, p.Validate())
}

func writeChainSyncRuntimeFiles(
	t *testing.T,
	role string,
) (ExperimentNode, chainSyncTopologyExpectation) {
	t.Helper()
	root := t.TempDir()
	state := filepath.Join(root, "state")
	topologyPath := filepath.Join(root, "topology.json")
	localRoots := []topology.TopologyConfigP2PLocalRoot{}
	if role == experiment.IOProfileChainSyncRoleExplorer {
		localRoots = append(localRoots, topology.TopologyConfigP2PLocalRoot{
			AccessPoints: []topology.TopologyConfigP2PAccessPoint{{
				Address: "127.0.0.1", Port: 3001,
			}},
			Valency: 1, WarmValency: 1,
		})
	}
	topologyBytes, err := json.Marshal(topology.TopologyConfig{
		LocalRoots: localRoots, UseLedgerAfterSlot: -1,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(topologyPath, topologyBytes, 0o600))
	configPath := filepath.Join(root, "node.yaml")
	configBytes := []byte("network: mainnet\nnetworkMagic: 764824073\n" +
		"databasePath: " + state + "\nsocketPath: " + filepath.Join(root, "node.socket") +
		"\nbindAddr: 127.0.0.1\nrelayPort: 3001\npeerSharing: false\n" +
		"topology: " + topologyPath + "\n")
	require.NoError(t, os.WriteFile(configPath, configBytes, 0o600))
	configDigest, err := experiment.FileSHA256(configPath)
	require.NoError(t, err)
	topologyDigest, err := experiment.FileSHA256(topologyPath)
	require.NoError(t, err)
	return ExperimentNode{
			Process: experiment.ProcessSpec{
				Arguments:      []string{"--config", configPath},
				StateDirectory: state,
				StartGate:      role == experiment.IOProfileChainSyncRoleExplorer,
				InputFiles: map[string]string{
					configPath: configDigest, topologyPath: topologyDigest,
				},
			},
			Endpoint: NodeEndpoint{Address: "127.0.0.1:3001"},
		}, chainSyncTopologyExpectation{
			role: role, serverAddress: "127.0.0.1:3001",
		}
}

func TestPreparedChainSyncRequiresExplorerGateOnly(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		mutate func(*NetworkExperiment)
	}{
		{
			name: "server gated",
			mutate: func(p *NetworkExperiment) {
				p.Nodes[0].Process.StartGate = true
			},
		},
		{
			name: "explorer ungated",
			mutate: func(p *NetworkExperiment) {
				p.Nodes[1].Process.StartGate = false
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p := preparedChainSyncPlan(t)
			test.mutate(&p)
			require.ErrorContains(
				t,
				p.Validate(),
				"start gate does not match its exact Dingo role",
			)
		})
	}
}

func TestLoadChainSyncRuntimeConfigRequiresExplorerGateOnly(t *testing.T) {
	t.Parallel()
	for _, role := range []string{
		experiment.IOProfileChainSyncRoleChainDBServer,
		experiment.IOProfileChainSyncRoleExplorer,
	} {
		t.Run(role, func(t *testing.T) {
			t.Parallel()
			n, expect := writeChainSyncRuntimeFiles(t, role)
			n.Process.StartGate = !n.Process.StartGate
			_, err := loadChainSyncRuntimeConfig(n, expect)
			require.ErrorContains(
				t,
				err,
				"start gate does not match its exact Dingo role",
			)
		})
	}
}

func TestLoadChainSyncRuntimeConfigAttestsExactTopology(t *testing.T) {
	t.Parallel()
	for _, role := range []string{
		experiment.IOProfileChainSyncRoleChainDBServer,
		experiment.IOProfileChainSyncRoleExplorer,
	} {
		t.Run(role, func(t *testing.T) {
			t.Parallel()
			n, expect := writeChainSyncRuntimeFiles(t, role)
			_, err := loadChainSyncRuntimeConfig(n, expect)
			require.NoError(t, err)
		})
	}
}

func rewriteChainSyncInput(
	t *testing.T,
	n *ExperimentNode,
	path string,
	raw []byte,
) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	n.Process.InputFiles[path] = digest
}

func TestLoadChainSyncRuntimeConfigRejectsMutatedClosure(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		mutate func(*testing.T, *ExperimentNode)
		want   string
	}{
		{"peer sharing", func(t *testing.T, n *ExperimentNode) {
			path := n.Process.Arguments[1]
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			rewriteChainSyncInput(t, n, path, []byte(strings.Replace(
				string(raw), "peerSharing: false", "peerSharing: true", 1,
			)))
		}, "explicit peer sharing disablement"},
		{"cardano path", func(t *testing.T, n *ExperimentNode) {
			path := n.Process.Arguments[1]
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			rewriteChainSyncInput(t, n, path, append(raw,
				[]byte("cardanoConfig: /unattested/config.json\n")...,
			))
		}, "exact embedded mainnet Cardano configuration"},
		{"genesis control group", func(t *testing.T, n *ExperimentNode) {
			path := n.Process.Arguments[1]
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			rewriteChainSyncInput(t, n, path, append(raw, []byte(
				"genesisBootstrap:\n  controlGroups:\n    - identity: alternate\n"+
					"      accessPoints:\n        - address: 127.0.0.1\n"+
					"          port: 3999\n",
			)...))
		}, "genesis bootstrap admits an alternate peer source"},
		{"external tls files", func(t *testing.T, n *ExperimentNode) {
			path := n.Process.Arguments[1]
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			rewriteChainSyncInput(t, n, path, append(raw, []byte(
				"tlsCertFilePath: /unattested/cert.pem\n"+
					"tlsKeyFilePath: /unattested/key.pem\n",
			)...))
		}, "unsupported integration or external input"},
		{"runtime tracing", func(t *testing.T, n *ExperimentNode) {
			path := n.Process.Arguments[1]
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			rewriteChainSyncInput(t, n, path, append(raw, []byte(
				"tracing: true\ntracingStdout: true\n",
			)...))
		}, "unsupported integration or external input"},
		{"server upstream", func(t *testing.T, n *ExperimentNode) {
			path := filepath.Join(filepath.Dir(n.Process.Arguments[1]), "topology.json")
			raw, err := json.Marshal(topology.TopologyConfig{
				UseLedgerAfterSlot: -1,
				LocalRoots: []topology.TopologyConfigP2PLocalRoot{{
					AccessPoints: []topology.TopologyConfigP2PAccessPoint{{
						Address: "127.0.0.1", Port: 3999,
					}},
					Valency: 1, WarmValency: 1,
				}},
			})
			require.NoError(t, err)
			rewriteChainSyncInput(t, n, path, raw)
		}, "server topology admits an upstream"},
		{"topology not attested", func(t *testing.T, n *ExperimentNode) {
			delete(n.Process.InputFiles, filepath.Join(
				filepath.Dir(n.Process.Arguments[1]), "topology.json",
			))
		}, "not an attested input"},
		{"hostname endpoint", func(_ *testing.T, n *ExperimentNode) {
			n.Endpoint.Address = "localhost:3001"
		}, "runtime listener differs"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			n, expect := writeChainSyncRuntimeFiles(
				t, experiment.IOProfileChainSyncRoleChainDBServer,
			)
			test.mutate(t, &n)
			_, err := loadChainSyncRuntimeConfig(n, expect)
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestLoadChainSyncRuntimeConfigRechecksInputsAfterLoading(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"config", "topology"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			n, expect := writeChainSyncRuntimeFiles(
				t, experiment.IOProfileChainSyncRoleChainDBServer,
			)
			configPath := n.Process.Arguments[1]
			topologyPath := filepath.Join(
				filepath.Dir(configPath),
				"topology.json",
			)
			loaders := chainSyncConfigLoaders{
				loadNodeConfig: func(cfg *config.Config) (*cardano.CardanoNodeConfig, error) {
					loaded, err := nodestorage.LoadNodeConfig(cfg)
					if target == "config" {
						require.NoError(
							t,
							os.WriteFile(configPath, []byte("changed"), 0o600),
						)
					} else {
						require.NoError(t, os.WriteFile(topologyPath, []byte("{}"), 0o600))
					}
					return loaded, err
				},
			}
			_, err := loadChainSyncRuntimeConfigWith(n, expect, loaders)
			require.ErrorContains(t, err, "digest differs")
		})
	}
}

func TestValidateChainSyncTopologyRejectsAlternateSources(t *testing.T) {
	t.Parallel()
	server := chainSyncTopologyExpectation{
		role:          experiment.IOProfileChainSyncRoleChainDBServer,
		serverAddress: "127.0.0.1:3001",
	}
	explorer := chainSyncTopologyExpectation{
		role:          experiment.IOProfileChainSyncRoleExplorer,
		serverAddress: "127.0.0.1:3001",
	}
	exactExplorer := func() *topology.TopologyConfig {
		return &topology.TopologyConfig{
			UseLedgerAfterSlot: -1,
			LocalRoots: []topology.TopologyConfigP2PLocalRoot{{
				AccessPoints: []topology.TopologyConfigP2PAccessPoint{{
					Address: "127.0.0.1", Port: 3001,
				}},
				Valency: 1, WarmValency: 1,
			}},
		}
	}
	require.NoError(t, validateChainSyncTopology(&topology.TopologyConfig{
		UseLedgerAfterSlot: -1,
	}, server))
	require.NoError(t, validateChainSyncTopology(exactExplorer(), explorer))
	for _, test := range []struct {
		name   string
		expect chainSyncTopologyExpectation
		mutate func(*topology.TopologyConfig)
	}{
		{"server local root", server, func(c *topology.TopologyConfig) { c.LocalRoots = exactExplorer().LocalRoots }},
		{"public root", explorer, func(c *topology.TopologyConfig) { c.PublicRoots = []topology.TopologyConfigP2PPublicRoot{{}} }},
		{"bootstrap", explorer, func(c *topology.TopologyConfig) {
			c.BootstrapPeers = []topology.TopologyConfigP2PBootstrapPeer{{Address: "relay", Port: 3001}}
		}},
		{"ledger peers", explorer, func(c *topology.TopologyConfig) { c.UseLedgerAfterSlot = 0 }},
		{"snapshot", explorer, func(c *topology.TopologyConfig) { c.PeerSnapshotFile = "snapshot.json" }},
		{"alternate server", explorer, func(c *topology.TopologyConfig) { c.LocalRoots[0].AccessPoints[0].Port++ }},
		{"second root", explorer, func(c *topology.TopologyConfig) {
			c.LocalRoots = append(c.LocalRoots, topology.TopologyConfigP2PLocalRoot{})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg := exactExplorer()
			if test.expect.role == experiment.IOProfileChainSyncRoleChainDBServer {
				cfg.LocalRoots = nil
			}
			test.mutate(cfg)
			require.Error(t, validateChainSyncTopology(cfg, test.expect))
		})
	}
}
