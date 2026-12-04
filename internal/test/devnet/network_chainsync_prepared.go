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
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	db "github.com/blinklabs-io/bark/proto/v1alpha1/database"
	dbconnect "github.com/blinklabs-io/bark/proto/v1alpha1/database/databasev1alpha1connect"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/immutable"
	dblifecycle "github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/node"
	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/mithril"
	"github.com/blinklabs-io/dingo/topology"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

const mainnetNetworkMagic = 764824073

type chainSyncMaterialization interface {
	ImmutableDB() (*immutable.ImmutableDb, error)
	ImmutableDBView(
		*mithril.CertifiedImmutablePrefix,
	) (*immutable.ImmutableDb, error)
	Close() error
}

type chainSyncProcess interface {
	Alive() error
	VerifyState() error
	VerifyEndpoint(context.Context, string) error
	Wait(context.Context) error
	ReleaseStartGate(func() error) error
	Stop(context.Context) error
}

type chainSyncPointObservation struct {
	NtN mithrilidentity.Point `json:"ntn"`
	NtC mithrilidentity.Point `json:"ntc"`
}

type chainSyncEvidence interface {
	Prepare() error
	Track(ExperimentNode, chainSyncProcess) error
	Ready(mithrilidentity.Prefix, mithrilidentity.Prefix) error
	Start(time.Time, time.Duration) error
	End(
		time.Time,
		time.Time,
		time.Duration,
		mithrilidentity.Point,
		chainSyncPointObservation,
	) error
	Finish() error
}

type chainSyncDeps struct {
	states                 *chainSyncStateOwner
	prepareState           func(string) error
	loadConfig             func(ExperimentNode, chainSyncTopologyExpectation) (*config.Config, error)
	resolve                func(context.Context, mithril.BootstrapConfig, uint64) (*mithril.CertifiedImmutablePrefix, error)
	materialize            func(context.Context, mithril.BootstrapConfig, *mithril.CertifiedImmutablePrefix) (chainSyncMaterialization, error)
	replay                 func(context.Context, *config.Config, *immutable.ImmutableDb, ocommon.Point) error
	start                  func(context.Context, ExperimentNode) (chainSyncProcess, error)
	startGated             func(context.Context, ExperimentNode) (chainSyncProcess, error)
	waitPoint              func(context.Context, ExperimentNode, chainSyncProcess, ocommon.Point) (chainSyncPointObservation, error)
	waitSlot               func(context.Context, ExperimentNode, chainSyncProcess, uint64) (mithrilidentity.Point, error)
	snapshot               func(context.Context, ExperimentNode, chainSyncProcess, *config.Config, uint64, mithrilidentity.Point) (string, error)
	deleteSnapshot         func(context.Context, ExperimentNode, chainSyncProcess, *config.Config, string) error
	record                 func(string, any) error
	evidence               chainSyncEvidence
	now                    func() time.Time
	snapshotNow            func() time.Time
	publishSnapshotOutcome func()
}

type chainSyncSnapshotOutcome struct {
	err         error
	completedAt time.Time
}

type chainSyncStateOwner struct {
	root   string
	remove func(string) error
	paths  []string
}

func newChainSyncStateOwner(
	root string,
	remove func(string) error,
) *chainSyncStateOwner {
	return &chainSyncStateOwner{root: filepath.Clean(root), remove: remove}
}

func (o *chainSyncStateOwner) Register(path string) error {
	if !filepath.IsAbs(o.root) || !filepath.IsAbs(path) {
		return errors.New("prepared ChainSync state is outside its owned root")
	}
	root, err := normalizeChainSyncStatePath(o.root)
	if err != nil {
		return fmt.Errorf("normalizing prepared ChainSync state root: %w", err)
	}
	path, err = normalizeChainSyncStatePath(path)
	if err != nil {
		return fmt.Errorf("normalizing prepared ChainSync state: %w", err)
	}
	if !chainSyncPathContains(root, path, false) {
		return errors.New("prepared ChainSync state is outside its owned root")
	}
	for _, registered := range o.paths {
		if chainSyncPathsOverlap(registered, path) {
			return errors.New("prepared ChainSync state roots overlap")
		}
	}
	o.paths = append(o.paths, path)
	return nil
}

func normalizeChainSyncStatePath(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	absolute = filepath.Clean(absolute)
	for candidate := absolute; ; candidate = filepath.Dir(candidate) {
		resolved, resolveErr := filepath.EvalSymlinks(candidate)
		if resolveErr == nil {
			remainder, relErr := filepath.Rel(candidate, absolute)
			if relErr != nil {
				return "", relErr
			}
			return filepath.Clean(filepath.Join(resolved, remainder)), nil
		}
		if !errors.Is(resolveErr, os.ErrNotExist) {
			return "", resolveErr
		}
		if filepath.Dir(candidate) == candidate {
			return absolute, nil
		}
	}
}

func chainSyncPathContains(root, path string, allowEqual bool) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil || filepath.IsAbs(rel) {
		return false
	}
	if rel == "." {
		return allowEqual
	}
	return rel != ".." &&
		!strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func chainSyncPathsOverlap(a, b string) bool {
	return chainSyncPathContains(a, b, true) ||
		chainSyncPathContains(b, a, true)
}

func (o *chainSyncStateOwner) Cleanup() error {
	var result error
	for _, path := range slices.Backward(o.paths) {
		result = errors.Join(result, o.remove(path))
	}
	o.paths = nil
	return result
}

type chainSyncTopologyExpectation struct {
	role          string
	serverAddress string
}

type chainSyncConfigLoaders struct {
	loadNodeConfig func(*config.Config) (*cardano.CardanoNodeConfig, error)
}

func (p NetworkExperiment) validatePreparedChainSync() error {
	if p.IOProfile == nil || p.IOProfile.Scenario != "chainsync" ||
		p.IOProfile.ChainSync == nil {
		return errors.New(
			"prepared ChainSync requires a resolved IO ChainSync profile",
		)
	}
	if p.Version != 1 || p.ID == "" || !filepath.IsAbs(p.ArtifactDirectory) ||
		p.MeasurementNS <= 0 || p.ReadinessNS <= 0 || p.DrainNS <= 0 ||
		p.HostCachePolicy != "uncontrolled" || p.NetworkMagic != mainnetNetworkMagic {
		return errors.New("incomplete prepared ChainSync trial declaration")
	}
	if p.Workload != "chainsync" || p.Peer != nil || p.Generator != nil ||
		p.GeneratorPrelaunch != nil || p.GeneratedGenesisBaseline != nil ||
		p.IOAnalysis != nil || len(p.Actions) != 0 || len(p.Plutus) != 0 ||
		len(p.BodyArchive) != 0 || p.Termination != nil || p.RequireUTC ||
		p.ClockUncertaintyNS != 0 || p.StabilityBlocks != 0 ||
		p.BodyQueueCapacity != 0 || p.MinimumInitialUTxOEntries != 0 ||
		p.GeneratedStakeDelegators != 0 || p.MinimumNewBlocks != 0 ||
		p.MinimumEpochTransitions != 0 {
		return errors.New(
			"prepared ChainSync cannot include a generic workload lifecycle",
		)
	}
	if !strings.HasSuffix(p.IOProfile.Name, "-notracer") {
		return errors.New(
			"prepared Dingo ChainSync does not execute the reference tracer",
		)
	}
	reference := p.IOProfile.ChainSync
	if reference.Preset != "mainnet" ||
		reference.ChainDBServer.Role != experiment.IOProfileChainSyncRoleChainDBServer ||
		reference.Explorer.Role != experiment.IOProfileChainSyncRoleExplorer ||
		reference.ShutdownOnSlotSynced != reference.ChainDBServer.CertifiedPrefix.Tip.Slot ||
		reference.Explorer.CertifiedPrefix.Tip.Slot >=
			reference.ChainDBServer.CertifiedPrefix.Tip.Slot {
		return errors.New(
			"prepared ChainSync points do not match the exact role lifecycle",
		)
	}
	plan := p.ChainSyncPrepared
	if plan.ChainDBServer == "" || plan.Explorer == "" ||
		plan.ChainDBServer == plan.Explorer || len(p.Nodes) != 2 {
		return errors.New(
			"prepared ChainSync requires two distinct role bindings",
		)
	}
	declaredInputs := make(map[string]string)
	artifactRoot, err := normalizeChainSyncStatePath(p.ArtifactDirectory)
	if err != nil {
		return fmt.Errorf(
			"normalizing prepared ChainSync artifact directory: %w",
			err,
		)
	}
	stateRoots := make([]string, 0, len(p.Nodes))
	roles := map[string]string{
		plan.ChainDBServer: experiment.IOProfileChainSyncRoleChainDBServer,
		plan.Explorer:      experiment.IOProfileChainSyncRoleExplorer,
	}
	seen := make(map[string]bool, 2)
	addresses := make(map[string]bool, 2)
	sockets := make(map[string]bool, 2)
	for _, n := range p.Nodes {
		role, ok := roles[n.Process.Name]
		if !ok || seen[role] || n.Mode != "managed" ||
			n.PID != 0 || n.StatePolicy != "fresh" || !n.Endpoint.IsDingo ||
			n.Endpoint.IsReference || n.Endpoint.Name != n.Process.Name ||
			n.Endpoint.Address == "" || n.Endpoint.Role != "" ||
			n.Endpoint.Container != "" || n.NtC == "" ||
			n.Eligible != (role == experiment.IOProfileChainSyncRoleExplorer) ||
			n.ProfileName != "" || n.RequireNative || n.RequiredPoint != nil ||
			n.Outcomes != nil || n.MempoolSampling != nil ||
			n.GoRuntimeSampling != nil || n.ReferenceTxConfiguration != nil ||
			n.ReferenceEventLog != nil {
			return errors.New(
				"prepared ChainSync node does not match its exact Dingo role",
			)
		}
		if n.Process.StartGate !=
			(role == experiment.IOProfileChainSyncRoleExplorer) {
			return errors.New(
				"prepared ChainSync start gate does not match its exact Dingo role",
			)
		}
		if addresses[n.Endpoint.Address] || sockets[n.NtC] {
			return errors.New(
				"prepared ChainSync role endpoints must be distinct",
			)
		}
		addresses[n.Endpoint.Address] = true
		sockets[n.NtC] = true
		if err := n.Process.Validate(); err != nil {
			return fmt.Errorf(
				"validating prepared ChainSync process %s: %w",
				n.Process.Name,
				err,
			)
		}
		if !filepath.IsAbs(n.Process.StateDirectory) {
			return errors.New(
				"prepared ChainSync state directory is not absolute",
			)
		}
		stateRoot, err := normalizeChainSyncStatePath(
			n.Process.StateDirectory,
		)
		if err != nil {
			return fmt.Errorf(
				"normalizing prepared ChainSync state directory: %w",
				err,
			)
		}
		if !chainSyncPathContains(artifactRoot, stateRoot, false) {
			return errors.New(
				"prepared ChainSync state is outside its artifact directory",
			)
		}
		for _, otherRoot := range stateRoots {
			if chainSyncPathsOverlap(otherRoot, stateRoot) {
				return errors.New(
					"prepared ChainSync state roots overlap",
				)
			}
		}
		stateRoots = append(stateRoots, stateRoot)
		seen[role] = true
		for path, digest := range n.Process.InputFiles {
			if previous := declaredInputs[path]; previous != "" &&
				previous != digest {
				return errors.New(
					"prepared ChainSync processes disagree on an input digest",
				)
			}
			declaredInputs[path] = digest
		}
	}
	if len(seen) != 2 {
		return errors.New("prepared ChainSync role binding is incomplete")
	}
	return p.IOProfile.ValidatePreparedChainSync(
		p.MeasurementNS,
		plan.Explorer,
		declaredInputs,
	)
}

func (p NetworkExperiment) chainSyncNode(name string) (ExperimentNode, error) {
	for _, n := range p.Nodes {
		if n.Process.Name == name {
			return n, nil
		}
	}
	return ExperimentNode{}, fmt.Errorf(
		"prepared ChainSync node %q is missing",
		name,
	)
}

func runPreparedChainSyncExperiment(
	tb interface{ Helper() },
	ctx context.Context,
	p NetworkExperiment,
	deps chainSyncDeps,
) (resultErr error) {
	tb.Helper()
	if err := p.validatePreparedChainSync(); err != nil {
		return err
	}
	server, err := p.chainSyncNode(p.ChainSyncPrepared.ChainDBServer)
	if err != nil {
		return err
	}
	explorer, err := p.chainSyncNode(p.ChainSyncPrepared.Explorer)
	if err != nil {
		return err
	}
	if deps.evidence == nil {
		return errors.New("prepared ChainSync evidence lifecycle is missing")
	}

	var (
		materialized    chainSyncMaterialization
		serverProcess   chainSyncProcess
		explorerProcess chainSyncProcess
	)
	defer func() {
		resultErr = errors.Join(resultErr, deps.evidence.Finish())
		stopCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx), time.Duration(p.DrainNS),
		)
		defer cancel()
		if explorerProcess != nil {
			resultErr = errors.Join(resultErr, explorerProcess.Stop(stopCtx))
		}
		if serverProcess != nil {
			resultErr = errors.Join(resultErr, serverProcess.Stop(stopCtx))
		}
		if materialized != nil {
			resultErr = errors.Join(resultErr, materialized.Close())
		}
		resultErr = errors.Join(resultErr, deps.states.Cleanup())
	}()
	if err = deps.evidence.Prepare(); err != nil {
		return fmt.Errorf("preparing ChainSync evidence: %w", err)
	}
	// Register both owned paths before the first preparation call. A failure
	// creating the first path must still clean either path left by a prior run.
	if err = deps.states.Register(server.Process.StateDirectory); err != nil {
		return err
	}
	if err = deps.states.Register(explorer.Process.StateDirectory); err != nil {
		return err
	}

	if err = deps.prepareState(server.Process.StateDirectory); err != nil {
		return fmt.Errorf("preparing ChainSync server state: %w", err)
	}
	if err = deps.prepareState(explorer.Process.StateDirectory); err != nil {
		return fmt.Errorf("preparing ChainSync explorer state: %w", err)
	}
	serverCfg, err := deps.loadConfig(server, chainSyncTopologyExpectation{
		role:          experiment.IOProfileChainSyncRoleChainDBServer,
		serverAddress: server.Endpoint.Address,
	})
	if err != nil {
		return fmt.Errorf(
			"loading ChainSync server runtime configuration: %w",
			err,
		)
	}
	explorerCfg, err := deps.loadConfig(explorer, chainSyncTopologyExpectation{
		role:          experiment.IOProfileChainSyncRoleExplorer,
		serverAddress: server.Endpoint.Address,
	})
	if err != nil {
		return fmt.Errorf(
			"loading ChainSync explorer runtime configuration: %w",
			err,
		)
	}
	serverBootstrap, err := chainSyncBootstrapConfig(serverCfg)
	if err != nil {
		return err
	}
	explorerBootstrap, err := chainSyncBootstrapConfig(explorerCfg)
	if err != nil {
		return err
	}
	if serverBootstrap.PinnedDigest != explorerBootstrap.PinnedDigest {
		return errors.New("ChainSync roles select different Mithril artifacts")
	}
	if err = validateChainSyncSnapshotRuntime(p, serverCfg, explorerCfg); err != nil {
		return err
	}
	reference := p.IOProfile.ChainSync
	serverPrefix, err := deps.resolve(
		ctx, serverBootstrap, reference.ChainDBServer.MainnetChunk,
	)
	if err != nil {
		return fmt.Errorf("resolving ChainSync server prefix: %w", err)
	}
	if serverPrefix.Identity() != reference.ChainDBServer.CertifiedPrefix {
		return errors.New(
			"resolved ChainSync server prefix differs from the pinned profile",
		)
	}
	explorerPrefix, err := deps.resolve(
		ctx, explorerBootstrap, reference.Explorer.MainnetChunk,
	)
	if err != nil {
		return fmt.Errorf("resolving ChainSync explorer prefix: %w", err)
	}
	if explorerPrefix.Identity() != reference.Explorer.CertifiedPrefix {
		return errors.New(
			"resolved ChainSync explorer prefix differs from the pinned profile",
		)
	}
	materialized, err = deps.materialize(ctx, serverBootstrap, serverPrefix)
	if err != nil {
		return fmt.Errorf("materializing ChainSync server prefix: %w", err)
	}
	serverDB, err := materialized.ImmutableDB()
	if err != nil {
		return err
	}
	explorerDB, err := materialized.ImmutableDBView(explorerPrefix)
	if err != nil {
		return err
	}
	if err = deps.replay(ctx, serverCfg, serverDB, serverPrefix.Tip); err != nil {
		return fmt.Errorf("replaying ChainSync server state: %w", err)
	}
	if err = deps.replay(ctx, explorerCfg, explorerDB, explorerPrefix.Tip); err != nil {
		return fmt.Errorf("replaying ChainSync explorer state: %w", err)
	}
	if err = materialized.Close(); err != nil {
		return fmt.Errorf("closing prepared ChainSync prefix: %w", err)
	}
	materialized = nil
	if err = deps.record("trial.prepared", map[string]any{
		"chaindb_server": serverPrefix.Identity(),
		"explorer":       explorerPrefix.Identity(),
	}); err != nil {
		return err
	}

	readyCtx, cancelReady := context.WithTimeout(
		ctx,
		time.Duration(p.ReadinessNS),
	)
	serverProcess, err = deps.start(readyCtx, server)
	if err == nil {
		err = deps.evidence.Track(server, serverProcess)
	}
	if err == nil {
		_, err = deps.waitPoint(
			readyCtx,
			server,
			serverProcess,
			serverPrefix.Tip,
		)
	}
	cancelReady()
	if err != nil {
		return fmt.Errorf("starting ChainSync server: %w", err)
	}
	explorerStartCtx, cancelExplorerStart := context.WithTimeout(
		ctx, time.Duration(p.ReadinessNS),
	)
	explorerProcess, err = deps.startGated(explorerStartCtx, explorer)
	if err != nil {
		cancelExplorerStart()
		return fmt.Errorf("starting ChainSync explorer: %w", err)
	}
	if err = deps.evidence.Track(explorer, explorerProcess); err != nil {
		cancelExplorerStart()
		return fmt.Errorf("sampling ChainSync explorer baseline: %w", err)
	}
	if err = deps.evidence.Ready(
		serverPrefix.Identity(),
		explorerPrefix.Identity(),
	); err != nil {
		cancelExplorerStart()
		return fmt.Errorf("recording ChainSync readiness: %w", err)
	}
	measurementStart := deps.now()
	completionDeadlineCtx, cancelCompletionDeadline := context.WithDeadline(
		ctx,
		measurementStart.Add(time.Duration(p.MeasurementNS)),
	)
	completionCtx, cancelCompletion := context.WithCancelCause(
		completionDeadlineCtx,
	)
	startSnapshots := make(chan struct{})
	snapshotResult := make(chan chainSyncSnapshotOutcome, 1)
	go func() {
		select {
		case <-completionCtx.Done():
			outcome := chainSyncSnapshotOutcome{
				err: context.Cause(completionCtx), completedAt: deps.snapshotNow(),
			}
			if deps.publishSnapshotOutcome != nil {
				deps.publishSnapshotOutcome()
			}
			snapshotResult <- outcome
			return
		case <-startSnapshots:
		}
		snapshotErr := runPreparedChainSyncSnapshots(
			completionCtx,
			p,
			explorer,
			explorerProcess,
			explorerCfg,
			explorerPrefix.Tip.Slot,
			serverPrefix.Tip.Slot,
			deps,
		)
		outcome := chainSyncSnapshotOutcome{
			err: snapshotErr, completedAt: deps.snapshotNow(),
		}
		if snapshotErr != nil {
			cancelCompletion(snapshotErr)
		}
		if deps.publishSnapshotOutcome != nil {
			deps.publishSnapshotOutcome()
		}
		snapshotResult <- outcome
	}()
	err = explorerProcess.ReleaseStartGate(func() error {
		return deps.evidence.Start(
			measurementStart,
			time.Duration(p.MeasurementNS),
		)
	})
	cancelExplorerStart()
	if err != nil {
		cancelCompletion(err)
		snapshotOutcome := <-snapshotResult
		cancelCompletionDeadline()
		return fmt.Errorf(
			"releasing ChainSync explorer after measurement boundary: %w",
			errors.Join(err, snapshotOutcome.err),
		)
	}
	close(startSnapshots)
	observed, err := deps.waitPoint(
		completionCtx,
		explorer,
		explorerProcess,
		serverPrefix.Tip,
	)
	targetObservedAt := deps.now()
	var pointFailureCause error
	if err != nil {
		pointFailureCause = fmt.Errorf(
			"prepared ChainSync point wait failed: %w",
			err,
		)
		cancelCompletion(pointFailureCause)
	}
	boundaryErr := errors.New(
		"prepared ChainSync snapshots did not complete before target observation",
	)
	if pointFailureCause == nil {
		cancelCompletion(boundaryErr)
	}
	snapshotOutcome := <-snapshotResult
	snapshotErr := snapshotOutcome.err
	cancelCompletionDeadline()
	if pointFailureCause == nil &&
		(snapshotOutcome.completedAt.IsZero() ||
			snapshotOutcome.completedAt.After(targetObservedAt)) {
		return fmt.Errorf(
			"running prepared ChainSync snapshots: %w",
			errors.Join(boundaryErr, snapshotErr),
		)
	}
	if snapshotErr != nil && (pointFailureCause == nil ||
		!errors.Is(snapshotErr, pointFailureCause)) {
		return fmt.Errorf(
			"running prepared ChainSync snapshots: %w",
			snapshotErr,
		)
	}
	if err != nil {
		return fmt.Errorf("waiting for ChainSync explorer completion: %w", err)
	}
	if snapshotErr != nil {
		return fmt.Errorf(
			"running prepared ChainSync snapshots: %w",
			snapshotErr,
		)
	}
	if err = deps.evidence.End(
		measurementStart,
		targetObservedAt,
		time.Duration(p.MeasurementNS),
		serverPrefix.Identity().Tip,
		observed,
	); err != nil {
		return fmt.Errorf("recording ChainSync completion: %w", err)
	}
	return nil
}

func runPreparedChainSyncProduction(
	tb interface{ Helper() },
	ctx context.Context,
	p NetworkExperiment,
) (resultErr error) {
	tb.Helper()
	runCtx, failRun := context.WithCancelCause(ctx)
	defer failRun(nil)
	ctx = runCtx
	if err := os.Mkdir(p.ArtifactDirectory, 0o700); err != nil {
		return err
	}
	journal, file, err := experiment.OpenJournal(
		filepath.Join(p.ArtifactDirectory, "execution.jsonl"),
	)
	if err != nil {
		return err
	}
	defer func() {
		resultErr = experiment.FinishRecording(
			journal, file, p.ArtifactDirectory, resultErr, nil,
		)
	}()
	evidence := newPreparedChainSyncEvidence(
		ctx,
		failRun,
		p,
		journal,
	)
	return runPreparedChainSyncExperiment(
		tb,
		ctx,
		p,
		productionChainSyncDeps(
			p.ArtifactDirectory,
			journal,
			evidence,
		),
	)
}

func productionChainSyncDeps(
	artifactDirectory string,
	journal *experiment.Journal,
	evidence chainSyncEvidence,
) chainSyncDeps {
	return chainSyncDeps{
		states:       newChainSyncStateOwner(artifactDirectory, os.RemoveAll),
		prepareState: prepareFreshExperimentState,
		loadConfig:   loadChainSyncRuntimeConfig,
		resolve:      mithril.ResolveCertifiedImmutablePrefix,
		materialize: func(ctx context.Context, cfg mithril.BootstrapConfig, prefix *mithril.CertifiedImmutablePrefix) (chainSyncMaterialization, error) {
			return mithril.MaterializeCertifiedImmutablePrefix(ctx, cfg, prefix)
		},
		replay: func(ctx context.Context, cfg *config.Config, db *immutable.ImmutableDb, point ocommon.Point) error {
			return node.LoadWithImmutableDBAtPoint(
				ctx,
				cfg,
				slog.New(slog.NewTextHandler(io.Discard, nil)),
				db,
				nil,
				point,
			)
		},
		start: func(ctx context.Context, n ExperimentNode) (chainSyncProcess, error) {
			return experiment.StartProcess(
				ctx, n.Process, artifactDirectory, journal, nil, nil,
			)
		},
		startGated: func(ctx context.Context, n ExperimentNode) (chainSyncProcess, error) {
			return experiment.StartProcessGated(
				ctx, n.Process, artifactDirectory, journal, nil, nil,
			)
		},
		waitPoint: awaitChainSyncPoint,
		waitSlot:  awaitChainSyncSlot,
		snapshot: func(ctx context.Context, n ExperimentNode, process chainSyncProcess, cfg *config.Config, slot uint64, observed mithrilidentity.Point) (string, error) {
			return createPreparedChainSyncSnapshot(
				ctx, n, process, cfg, slot, observed, journal,
			)
		},
		deleteSnapshot: func(ctx context.Context, n ExperimentNode, process chainSyncProcess, cfg *config.Config, id string) error {
			return deletePreparedChainSyncSnapshot(
				ctx, n, process, cfg, id, journal,
			)
		},
		record: func(kind string, data any) error {
			return journal.Append("controller", 0, kind, time.Now(), data)
		},
		evidence:    evidence,
		now:         time.Now,
		snapshotNow: time.Now,
	}
}

func validateChainSyncSnapshotRuntime(
	p NetworkExperiment,
	serverCfg *config.Config,
	explorerCfg *config.Config,
) error {
	if serverCfg.BarkPort != 0 ||
		serverCfg.DatabaseLifecycle.SnapshotDir != "" {
		return errors.New(
			"prepared ChainSync support server must not expose snapshot lifecycle",
		)
	}
	if explorerCfg.BarkPort == 0 ||
		!filepath.IsAbs(explorerCfg.DatabaseLifecycle.SnapshotDir) {
		return errors.New(
			"prepared ChainSync explorer lacks its manual snapshot lifecycle",
		)
	}
	if _, err := preparedChainSyncDatabaseAddress(explorerCfg); err != nil {
		return err
	}
	settings, ok := p.IOProfile.NodeSettings[p.ChainSyncPrepared.Explorer]
	if !ok || settings.StorageBackend != fmt.Sprintf(
		"blob=%s;metadata=%s",
		explorerCfg.Plugins.Storage.Blob.Provider,
		explorerCfg.Plugins.Storage.Metadata.Provider,
	) || settings.StorageBackend != experiment.IOProfileDingoCoreStorage ||
		settings.TracingMode != experiment.IOProfileDingoTracingDisabled ||
		explorerCfg.Tracing || explorerCfg.TracingStdout {
		return errors.New(
			"prepared ChainSync measured-node settings differ from runtime",
		)
	}
	if explorerCfg.DatabaseLifecycle.SnapshotEnabled ||
		explorerCfg.DatabaseLifecycle.SnapshotCloudDestination != "" ||
		explorerCfg.DatabaseLifecycle.SnapshotCloudDestinationPrefix != "" ||
		explorerCfg.DatabaseLifecycle.SnapshotRetention != 0 {
		return errors.New(
			"prepared ChainSync snapshots must be controller-scheduled and local",
		)
	}
	root, err := normalizeChainSyncStatePath(p.ArtifactDirectory)
	if err != nil {
		return err
	}
	snapshotRoot, err := normalizeChainSyncStatePath(
		explorerCfg.DatabaseLifecycle.SnapshotDir,
	)
	if err != nil {
		return err
	}
	if !chainSyncPathContains(root, snapshotRoot, false) {
		return errors.New(
			"prepared ChainSync snapshot directory is outside its artifact directory",
		)
	}
	for _, node := range p.Nodes {
		stateRoot, stateErr := normalizeChainSyncStatePath(
			node.Process.StateDirectory,
		)
		if stateErr != nil {
			return stateErr
		}
		if chainSyncPathsOverlap(snapshotRoot, stateRoot) {
			return errors.New(
				"prepared ChainSync snapshot directory overlaps daemon state",
			)
		}
	}
	return nil
}

func chainSyncSnapshotSlots(
	policy experiment.IOProfileSnapshotPolicy,
	after uint64,
	target uint64,
) ([]uint64, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	if policy.Mode != experiment.IOProfileSnapshotsScheduled {
		return nil, errors.New(
			"prepared ChainSync requires scheduled snapshots",
		)
	}
	if after >= target {
		return nil, errors.New(
			"prepared ChainSync snapshot window is empty",
		)
	}
	first := policy.OffsetSlots
	if first <= after {
		steps := (after-first)/policy.IntervalSlots + 1
		if steps > (^uint64(0)-first)/policy.IntervalSlots {
			return nil, errors.New(
				"prepared ChainSync snapshot schedule overflows",
			)
		}
		first += steps * policy.IntervalSlots
	}
	var slots []uint64
	for slot := first; slot <= target; {
		slots = append(slots, slot)
		if ^uint64(0)-slot < policy.IntervalSlots {
			break
		}
		slot += policy.IntervalSlots
	}
	if len(slots) == 0 {
		return nil, errors.New(
			"prepared ChainSync snapshot schedule does not intersect the sync window",
		)
	}
	return slots, nil
}

func runPreparedChainSyncSnapshots(
	ctx context.Context,
	p NetworkExperiment,
	node ExperimentNode,
	process chainSyncProcess,
	cfg *config.Config,
	after uint64,
	target uint64,
	deps chainSyncDeps,
) error {
	policy, err := p.IOProfile.SnapshotPolicy()
	if err != nil {
		return err
	}
	slots, err := chainSyncSnapshotSlots(policy, after, target)
	if err != nil {
		return err
	}
	if deps.waitSlot == nil || deps.snapshot == nil ||
		deps.deleteSnapshot == nil {
		return errors.New(
			"prepared ChainSync snapshot lifecycle is incomplete",
		)
	}
	retained := make([]string, 0, policy.Retention)
	for _, slot := range slots {
		observed, waitErr := deps.waitSlot(ctx, node, process, slot)
		if waitErr != nil {
			return fmt.Errorf(
				"waiting for prepared ChainSync snapshot slot %d: %w",
				slot,
				waitErr,
			)
		}
		id, snapshotErr := deps.snapshot(
			ctx, node, process, cfg, slot, observed,
		)
		if snapshotErr != nil {
			return fmt.Errorf(
				"capturing prepared ChainSync snapshot at slot %d: %w",
				slot,
				snapshotErr,
			)
		}
		if id == "" || filepath.Base(id) != id || id == "." || id == ".." {
			return errors.New(
				"prepared ChainSync snapshot has an invalid identity",
			)
		}
		retained = append(retained, id)
		if uint64(len(retained)) <= policy.Retention {
			continue
		}
		if err = deps.deleteSnapshot(
			ctx, node, process, cfg, retained[0],
		); err != nil {
			return fmt.Errorf(
				"pruning prepared ChainSync snapshot %s: %w",
				retained[0],
				err,
			)
		}
		retained = retained[1:]
	}
	return nil
}

func preparedChainSyncDatabaseClient(
	cfg *config.Config,
) (dbconnect.DatabaseServiceClient, string, func(), error) {
	address, err := preparedChainSyncDatabaseAddress(cfg)
	if err != nil {
		return nil, "", func() {}, err
	}
	transport := &http.Transport{}
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	transport.Protocols.SetUnencryptedHTTP2(true)
	client := &http.Client{Transport: transport}
	return dbconnect.NewDatabaseServiceClient(
		client,
		"http://"+address,
	), address, transport.CloseIdleConnections, nil
}

func preparedChainSyncDatabaseAddress(cfg *config.Config) (string, error) {
	host := cfg.BarkHost
	if host == "" {
		host = "127.0.0.1"
	} else {
		ip := net.ParseIP(host)
		if ip == nil {
			return "", errors.New(
				"prepared ChainSync snapshot lifecycle has an invalid listener address",
			)
		}
		switch {
		case ip.IsLoopback():
		case ip.IsUnspecified() && ip.To4() != nil:
			host = "127.0.0.1"
		case ip.IsUnspecified():
			host = "::1"
		default:
			return "", errors.New(
				"prepared ChainSync snapshot lifecycle is not locally reachable",
			)
		}
	}
	return net.JoinHostPort(
		host,
		strconv.FormatUint(uint64(cfg.BarkPort), 10),
	), nil
}

func createPreparedChainSyncSnapshot(
	ctx context.Context,
	node ExperimentNode,
	process chainSyncProcess,
	cfg *config.Config,
	slot uint64,
	observed mithrilidentity.Point,
	journal *experiment.Journal,
) (string, error) {
	if observed.Slot < slot {
		return "", errors.New(
			"prepared ChainSync snapshot trigger precedes its scheduled slot",
		)
	}
	client, address, closeClient, err := preparedChainSyncDatabaseClient(cfg)
	if err != nil {
		return "", err
	}
	defer closeClient()
	if err = errors.Join(
		process.Alive(),
		process.VerifyState(),
		process.VerifyEndpoint(ctx, address),
	); err != nil {
		return "", err
	}
	runner := networkActions{journal: journal}
	response, err := client.CreateSnapshot(
		ctx,
		connect.NewRequest(&db.CreateSnapshotRequest{
			Name: fmt.Sprintf("chainsync-slot-%d", slot),
		}),
	)
	if err != nil {
		return "", err
	}
	if err = runner.record(node.Process.Name, "snapshot.accepted", response.Msg); err != nil {
		return "", err
	}
	id := response.Msg.GetSnapshotId()
	if id == "" || filepath.Base(id) != id || id == "." || id == ".." {
		return "", errors.New("invalid snapshot identity")
	}
	if err = runner.awaitOperation(
		ctx, node.Process.Name, client, response.Msg.GetOperationId(),
	); err != nil {
		return "", err
	}
	verify, err := client.VerifySnapshot(
		ctx,
		connect.NewRequest(&db.VerifySnapshotRequest{SnapshotId: id}),
	)
	if err != nil {
		return "", err
	}
	if err = runner.record(
		node.Process.Name,
		"snapshot.verify.accepted",
		verify.Msg,
	); err != nil {
		return "", err
	}
	if err = runner.awaitOperation(
		ctx, node.Process.Name, client, verify.Msg.GetOperationId(),
	); err != nil {
		return "", err
	}
	directory := filepath.Join(cfg.DatabaseLifecycle.SnapshotDir, id)
	manifest, err := dblifecycle.ReadManifest(directory)
	if err != nil {
		return "", err
	}
	digest, err := experiment.FileSHA256(
		filepath.Join(directory, dblifecycle.ManifestFileName),
	)
	if err != nil {
		return "", err
	}
	if len(manifest.TipHash) != 32 || manifest.TipBlockNumber == 0 ||
		manifest.TipSlot < slot {
		return "", errors.New(
			"prepared ChainSync snapshot has no complete scheduled ledger point",
		)
	}
	if err = journal.Append(
		node.Process.Name,
		0,
		"snapshot.verified",
		time.Now(),
		map[string]any{
			"id":                   fmt.Sprintf("chainsync-slot-%d", slot),
			"snapshot_id":          id,
			"manifest":             manifest,
			"manifest_sha256":      digest,
			"scheduled_chain_slot": slot,
			"trigger_chain_slot":   observed.Slot,
			"completion_boundary":  "dingo_durable_manifest_verified",
		},
	); err != nil {
		return "", err
	}
	return id, nil
}

func deletePreparedChainSyncSnapshot(
	ctx context.Context,
	node ExperimentNode,
	process chainSyncProcess,
	cfg *config.Config,
	id string,
	journal *experiment.Journal,
) error {
	client, address, closeClient, err := preparedChainSyncDatabaseClient(cfg)
	if err != nil {
		return err
	}
	defer closeClient()
	if err := errors.Join(
		process.Alive(),
		process.VerifyState(),
		process.VerifyEndpoint(ctx, address),
	); err != nil {
		return err
	}
	response, err := client.DeleteSnapshot(
		ctx,
		connect.NewRequest(&db.DeleteSnapshotRequest{SnapshotId: id}),
	)
	if err != nil {
		return err
	}
	deletedAt := response.Msg.GetDeletedAt()
	if deletedAt == nil || !deletedAt.IsValid() {
		return errors.New("prepared ChainSync snapshot deletion has no valid timestamp")
	}
	if err = confirmPreparedChainSyncSnapshotDeleted(
		cfg.DatabaseLifecycle.SnapshotDir,
		id,
	); err != nil {
		return err
	}
	return journal.Append(
		node.Process.Name,
		0,
		"snapshot.retention.deleted",
		time.Now(),
		map[string]any{
			"snapshot_id": id,
			"deleted_at":  deletedAt.AsTime(),
		},
	)
}

func confirmPreparedChainSyncSnapshotDeleted(root, id string) error {
	if id == "" || filepath.Base(id) != id || id == "." || id == ".." {
		return errors.New("invalid snapshot identity")
	}
	_, err := os.Lstat(filepath.Join(root, id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("deleted prepared ChainSync snapshot is still present")
}

func loadChainSyncRuntimeConfig(
	n ExperimentNode,
	expect chainSyncTopologyExpectation,
) (*config.Config, error) {
	return loadChainSyncRuntimeConfigWith(
		n,
		expect,
		chainSyncConfigLoaders{
			loadNodeConfig: nodestorage.LoadNodeConfig,
		},
	)
}

func loadChainSyncRuntimeConfigWith(
	n ExperimentNode,
	expect chainSyncTopologyExpectation,
	loaders chainSyncConfigLoaders,
) (*config.Config, error) {
	if n.Process.StartGate !=
		(expect.role == experiment.IOProfileChainSyncRoleExplorer) {
		return nil, errors.New(
			"prepared ChainSync start gate does not match its exact Dingo role",
		)
	}
	if len(n.Process.Arguments) != 2 || n.Process.Arguments[0] != "--config" {
		return nil, errors.New(
			"prepared ChainSync admits only one --config process argument",
		)
	}
	for _, entry := range n.Process.Environment {
		name, _, _ := strings.Cut(entry, "=")
		switch name {
		case "PATH", "HOME", "GOMAXPROCS":
		default:
			return nil, fmt.Errorf(
				"prepared ChainSync process environment %q can alter runtime configuration",
				name,
			)
		}
	}
	path, err := selectedLiteralArgument(n.Process.Arguments, "--config")
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) {
		return nil, errors.New(
			"prepared ChainSync Dingo configuration is not absolute",
		)
	}
	if _, err = attestedProcessInput(n.Process, path); err != nil {
		return nil, err
	}
	cfg, err := config.LoadConfigFileExact(path)
	if err != nil {
		return nil, err
	}
	if cfg.HasNamedChains() {
		return nil, errors.New(
			"prepared ChainSync requires one unnamed Dingo chain",
		)
	}
	if err = cfg.Validate(config.RunModeServe); err != nil {
		return nil, fmt.Errorf(
			"validating prepared ChainSync runtime configuration: %w",
			err,
		)
	}
	if cfg.Network != "mainnet" ||
		(cfg.NetworkMagic != 0 && cfg.NetworkMagic != mainnetNetworkMagic) ||
		filepath.Clean(
			cfg.DatabasePath,
		) != filepath.Clean(
			n.Process.StateDirectory,
		) {
		return nil, errors.New(
			"prepared ChainSync runtime configuration has the wrong mainnet identity or state path",
		)
	}
	if cfg.CardanoConfig != "" {
		return nil, errors.New(
			"prepared ChainSync requires the exact embedded mainnet Cardano configuration",
		)
	}
	if cfg.Topology == "" || !filepath.IsAbs(cfg.Topology) {
		return nil, errors.New(
			"prepared ChainSync requires an absolute attested topology file",
		)
	}
	if cfg.PeerSharing == nil || *cfg.PeerSharing ||
		cfg.AdvertiseAddress != "" {
		return nil, errors.New(
			"prepared ChainSync requires explicit peer sharing disablement",
		)
	}
	if len(cfg.GenesisBootstrap.ControlGroups) != 0 {
		return nil, errors.New(
			"prepared ChainSync genesis bootstrap admits an alternate peer source",
		)
	}
	if err = validateChainSyncRuntimeClosure(cfg); err != nil {
		return nil, err
	}
	if err = validateChainSyncEndpointConfig(cfg, n.Endpoint.Address); err != nil {
		return nil, err
	}
	topologyBytes, err := attestedProcessInput(n.Process, cfg.Topology)
	if err != nil {
		return nil, err
	}
	nodeCfg, err := loaders.loadNodeConfig(cfg)
	if err != nil {
		return nil, err
	}
	if nodeCfg.ShelleyGenesis() == nil ||
		nodeCfg.ShelleyGenesis().NetworkMagic != mainnetNetworkMagic {
		return nil, errors.New(
			"prepared ChainSync Cardano configuration is not mainnet",
		)
	}
	topologyCfg, err := topology.NewTopologyConfigFromReader(
		bytes.NewReader(topologyBytes),
	)
	if err != nil {
		return nil, err
	}
	if err = validateChainSyncTopology(topologyCfg, expect); err != nil {
		return nil, err
	}
	if _, err = attestedProcessInput(n.Process, path); err != nil {
		return nil, err
	}
	if _, err = attestedProcessInput(n.Process, cfg.Topology); err != nil {
		return nil, err
	}
	return cfg, nil
}

func validateChainSyncRuntimeClosure(cfg *config.Config) error {
	if cfg.StorageMode != "core" || cfg.RunMode != config.RunModeServe ||
		cfg.BlockProducer || cfg.DMQ.Enabled || cfg.Mithril.Enabled ||
		cfg.KoiosParity.Enabled || cfg.TokenRegistry.Enabled ||
		cfg.Midnight.Enabled || cfg.Midnight.ServerEnabled ||
		cfg.Midnight.ReflectionEnabled || cfg.HistoryExpiry.Enabled ||
		cfg.Tracing || cfg.TracingComplete || cfg.TracingEndpoint != "" ||
		cfg.TracingStdout || len(cfg.TracingAlwaysSamplePools) != 0 ||
		cfg.BarkLifecycleEnabled || cfg.BarkEventEnabled ||
		cfg.BarkEventPublishEnabled || len(cfg.BarkEventSources) != 0 ||
		len(cfg.BarkBlockDownloadHosts) != 0 ||
		cfg.DatabaseLifecycle.SnapshotEnabled || cfg.TlsCertFilePath != "" ||
		cfg.TlsKeyFilePath != "" || cfg.BarkClientCAFilePath != "" ||
		cfg.DMQ.TopologyFile != "" || cfg.ShelleyVRFKey != "" ||
		cfg.ShelleyKESKey != "" || cfg.ShelleyOperationalCertificate != "" ||
		cfg.ShelleyKESAgentClientCertFile != "" ||
		cfg.ShelleyKESAgentClientKeyFile != "" ||
		cfg.LeiosVoteSigningKeyFile != "" ||
		len(cfg.BlockProducerPools) != 0 ||
		cfg.DatabaseLifecycle.SnapshotTrustKeyFile != "" ||
		cfg.Mithril.Server.AncillarySigningKeyFile != "" ||
		cfg.Mithril.Server.Aggregator.GenesisSigningKeyFile != "" ||
		cfg.Mithril.Server.Aggregator.OperatorTokenFile != "" ||
		cfg.API.TLS.CertFilePath != nil || cfg.API.TLS.KeyFilePath != nil {
		return errors.New(
			"prepared ChainSync runtime enables an unsupported integration or external input",
		)
	}
	if len(cfg.Plugins.Extra) != 0 ||
		cfg.Plugins.Storage.Blob.Provider != "badger" ||
		len(cfg.Plugins.Storage.Blob.Config) != 0 ||
		cfg.Plugins.Storage.Metadata.Provider != "sqlite" ||
		len(cfg.Plugins.Storage.Metadata.Config) != 0 ||
		cfg.Plugins.Consensus.Provider != "praos" ||
		cfg.Plugins.Mempool.Provider != config.DefaultMempoolImplementation ||
		cfg.Plugins.API.Blockfrost.Provider != "builtin" ||
		cfg.Plugins.API.Kupo.Provider != "builtin" ||
		cfg.Plugins.API.Mesh.Provider != "builtin" ||
		cfg.Plugins.API.Utxorpc.Provider != "builtin" ||
		cfg.Plugins.API.Mcp.Provider != "builtin" {
		return errors.New(
			"prepared ChainSync requires the built-in runtime plugin closure",
		)
	}
	for name, selection := range map[string]map[string]any{
		"consensus":  cfg.Plugins.Consensus.Config,
		"mempool":    cfg.Plugins.Mempool.Config,
		"blockfrost": cfg.Plugins.API.Blockfrost.Config,
		"kupo":       cfg.Plugins.API.Kupo.Config,
		"mesh":       cfg.Plugins.API.Mesh.Config,
		"utxorpc":    cfg.Plugins.API.Utxorpc.Config,
		"mcp":        cfg.Plugins.API.Mcp.Config,
	} {
		if chainSyncPluginConfigReferencesFile(selection) {
			return fmt.Errorf(
				"prepared ChainSync plugin %s references an external file",
				name,
			)
		}
	}
	return nil
}

func chainSyncPluginConfigReferencesFile(values map[string]any) bool {
	for key, value := range values {
		lower := strings.ToLower(key)
		if (strings.Contains(lower, "file") || strings.Contains(lower, "path")) &&
			value != nil &&
			fmt.Sprint(value) != "" {
			return true
		}
		if nested, ok := value.(map[string]any); ok &&
			chainSyncPluginConfigReferencesFile(nested) {
			return true
		}
	}
	return false
}

func validateChainSyncEndpointConfig(cfg *config.Config, address string) error {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("prepared ChainSync endpoint: %w", err)
	}
	ip := net.ParseIP(host)
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 || ip == nil || !ip.IsLoopback() ||
		cfg.BindAddr != host || cfg.RelayPort != uint(port) {
		return errors.New(
			"prepared ChainSync runtime listener differs from its declared endpoint",
		)
	}
	return nil
}

func validateChainSyncTopology(
	topologyCfg *topology.TopologyConfig,
	expect chainSyncTopologyExpectation,
) error {
	if topologyCfg == nil || topologyCfg.UseLedgerAfterSlot != -1 ||
		topologyCfg.PeerSnapshotFile != "" || topologyCfg.PeerSnapshot != nil ||
		len(
			topologyCfg.PublicRoots,
		) != 0 || len(topologyCfg.BootstrapPeers) != 0 {
		return errors.New(
			"prepared ChainSync topology admits an alternate peer source",
		)
	}
	if expect.role == experiment.IOProfileChainSyncRoleChainDBServer {
		if len(topologyCfg.LocalRoots) != 0 {
			return errors.New(
				"prepared ChainSync server topology admits an upstream",
			)
		}
		return nil
	}
	if expect.role != experiment.IOProfileChainSyncRoleExplorer ||
		len(topologyCfg.LocalRoots) != 1 {
		return errors.New("prepared ChainSync explorer topology is not exact")
	}
	root := topologyCfg.LocalRoots[0]
	host, portText, err := net.SplitHostPort(expect.serverAddress)
	if err != nil {
		return fmt.Errorf("prepared ChainSync server endpoint: %w", err)
	}
	ip := net.ParseIP(host)
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 || ip == nil || !ip.IsLoopback() ||
		len(root.AccessPoints) != 1 ||
		root.AccessPoints[0].Address != host || root.AccessPoints[0].Port != uint(port) ||
		root.Advertise || root.Trustable || root.Valency != 1 || root.WarmValency != 1 {
		return errors.New(
			"prepared ChainSync explorer topology does not name exactly its server",
		)
	}
	return nil
}

func chainSyncBootstrapConfig(
	cfg *config.Config,
) (mithril.BootstrapConfig, error) {
	nodeCfg, err := nodestorage.LoadNodeConfig(cfg)
	if err != nil {
		return mithril.BootstrapConfig{}, err
	}
	if cfg.Mithril.PinnedDigest == "" || !cfg.Mithril.VerifyCertificates ||
		nodeCfg.MithrilGenesisVerificationKey == "" {
		return mithril.BootstrapConfig{}, errors.New(
			"prepared ChainSync requires a pinned, certificate-verified Mithril artifact",
		)
	}
	var idle time.Duration
	if cfg.Mithril.DownloadIdleTimeout != "" {
		idle, err = time.ParseDuration(cfg.Mithril.DownloadIdleTimeout)
		if err != nil {
			return mithril.BootstrapConfig{}, err
		}
	}
	return mithril.BootstrapConfig{
		Network:                  "mainnet",
		Backend:                  cfg.Mithril.Backend,
		AggregatorURL:            cfg.Mithril.AggregatorURL,
		AllowInsecureHTTP:        cfg.Mithril.AllowInsecureHTTP,
		DownloadDir:              cfg.Mithril.DownloadDir,
		VerifyCertificateChain:   true,
		GenesisVerificationKey:   nodeCfg.MithrilGenesisVerificationKey,
		AncillaryVerificationKey: nodeCfg.MithrilGenesisAncillaryVerificationKey,
		DownloadIdleTimeout:      idle,
		DownloadMaxIdleRetries:   cfg.Mithril.DownloadMaxIdleRetries,
		DownloadMaxBytes:         cfg.Mithril.DownloadMaxBytes,
		PinnedDigest:             cfg.Mithril.PinnedDigest,
		CertificateCache:         mithril.NewCertificateCache(),
	}, nil
}

func awaitChainSyncPoint(
	ctx context.Context,
	n ExperimentNode,
	process chainSyncProcess,
	want ocommon.Point,
) (chainSyncPointObservation, error) {
	var observed chainSyncPointObservation
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := process.Alive(); err != nil {
			return observed, fmt.Errorf(
				"process exited before reaching required point: %w",
				err,
			)
		}
		if err := errors.Join(
			process.VerifyState(),
			process.VerifyEndpoint(ctx, n.Endpoint.Address),
			process.VerifyEndpoint(ctx, n.NtC),
		); err == nil {
			ntn, ntnErr := queryChainSyncNtNPoint(
				ctx,
				n.Endpoint,
				mainnetNetworkMagic,
			)
			ntc, ntcErr := queryChainSyncNtCPoint(
				ctx,
				n.NtC,
				mainnetNetworkMagic,
			)
			if ntnErr == nil {
				observed.NtN = chainSyncObservedPoint(ntn)
			}
			if ntcErr == nil {
				observed.NtC = chainSyncObservedPoint(ntc)
			}
			if ntnErr == nil && ntcErr == nil &&
				ntn.Slot == want.Slot && bytes.Equal(ntn.Hash, want.Hash) &&
				ntc.Slot == want.Slot && bytes.Equal(ntc.Hash, want.Hash) {
				return observed, nil
			}
			if ntnErr == nil && ntn.Slot >= want.Slot &&
				(ntn.Slot != want.Slot || !bytes.Equal(ntn.Hash, want.Hash)) {
				return observed, fmt.Errorf(
					"NtN reached slot %d without required point at slot %d",
					ntn.Slot, want.Slot,
				)
			}
			if ntcErr == nil && ntc.Slot >= want.Slot &&
				(ntc.Slot != want.Slot || !bytes.Equal(ntc.Hash, want.Hash)) {
				return observed, fmt.Errorf(
					"NtC reached slot %d without required point at slot %d",
					ntc.Slot, want.Slot,
				)
			}
		}
		select {
		case <-ctx.Done():
			return observed, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func awaitChainSyncSlot(
	ctx context.Context,
	n ExperimentNode,
	process chainSyncProcess,
	want uint64,
) (mithrilidentity.Point, error) {
	var observed mithrilidentity.Point
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := process.Alive(); err != nil {
			return observed, fmt.Errorf(
				"process exited before reaching snapshot slot: %w",
				err,
			)
		}
		if err := errors.Join(
			process.VerifyState(),
			process.VerifyEndpoint(ctx, n.NtC),
		); err == nil {
			point, pointErr := queryChainSyncNtCPoint(
				ctx,
				n.NtC,
				mainnetNetworkMagic,
			)
			if pointErr == nil {
				observed = chainSyncObservedPoint(point)
				if point.Slot >= want {
					return observed, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return observed, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func chainSyncObservedPoint(point ocommon.Point) mithrilidentity.Point {
	return mithrilidentity.Point{
		Slot: point.Slot,
		Hash: hex.EncodeToString(point.Hash),
	}
}

func queryChainSyncNtNPoint(
	ctx context.Context,
	endpoint NodeEndpoint,
	magic uint32,
) (ocommon.Point, error) {
	h := &TestHarness{
		endpoints: endpointSlice(endpoint), networkMagic: magic,
		tipConnections: make(map[string]*chainTipConnection),
	}
	conn, err := h.dialTipConnection(ctx, endpoint)
	if err != nil {
		return ocommon.Point{}, err
	}
	defer func() { _ = conn.conn.Close(context.WithoutCancel(ctx)) }()
	tip, err := queryTipWithContext(ctx, endpoint, conn)
	return ocommon.NewPoint(tip.SlotNumber, tip.Hash), err
}

func endpointSlice(endpoint NodeEndpoint) []NodeEndpoint {
	return []NodeEndpoint{endpoint}
}

func queryChainSyncNtCPoint(
	ctx context.Context,
	address string,
	magic uint32,
) (ocommon.Point, error) {
	conn, err := nodeparity.Dial(ctx, address, magic)
	if err != nil {
		return ocommon.Point{}, err
	}
	point, _, pointErr := appliedLedgerTip(conn)
	return ocommon.NewPoint(point.Slot, point.Hash), errors.Join(
		pointErr,
		conn.Close(context.WithoutCancel(ctx)),
	)
}
