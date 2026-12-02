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
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	db "github.com/blinklabs-io/bark/proto/v1alpha1/database"
	dbconnect "github.com/blinklabs-io/bark/proto/v1alpha1/database/databasev1alpha1connect"
	lc "github.com/blinklabs-io/bark/proto/v1alpha1/lifecycle"
	lcconnect "github.com/blinklabs-io/bark/proto/v1alpha1/lifecycle/lifecyclev1alpha1connect"
	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// NetworkAction schedules existing lifecycle APIs during the fixed offer window.
// MinimumMempool is checked through the actual daemon's NtC snapshot, never
// inferred from generator throughput. A zero explicitly allows an idle action.
type NetworkAction struct {
	ID                string  `json:"id"`
	Node              string  `json:"node"`
	Kind              string  `json:"kind"`
	AtNS              int64   `json:"at_ns"`
	AtSlot            *uint64 `json:"at_slot,omitempty"`
	EverySlots        uint64  `json:"every_slots,omitempty"`
	TimeoutNS         int64   `json:"timeout_ns"`
	MaximumLatenessNS int64   `json:"maximum_lateness_ns"`
	BarkURL           string  `json:"bark_url"`
	MinimumMempool    uint32  `json:"minimum_mempool"`
	SnapshotDirectory string  `json:"snapshot_directory,omitempty"`
	SnapshotFrom      string  `json:"snapshot_from,omitempty"`
}

func (p NetworkExperiment) validateActions() error {
	seen := make(map[string]NetworkAction)
	var previous int64 = -1
	hasFixed, hasSlotSchedule := false, false
	for _, a := range p.Actions {
		slotSchedule := a.AtSlot != nil || a.EverySlots != 0
		hasSlotSchedule = hasSlotSchedule || slotSchedule
		hasFixed = hasFixed || !slotSchedule
		if a.ID == "" || strings.ContainsAny(a.ID, "/\\\x00") ||
			a.TimeoutNS <= 0 {
			return errors.New(
				"incomplete, unordered or out-of-window lifecycle action",
			)
		}
		if slotSchedule {
			if a.Kind != "snapshot" || a.AtSlot == nil || a.EverySlots == 0 ||
				a.AtNS != 0 || a.MaximumLatenessNS != 0 ||
				a.TimeoutNS > p.MeasurementNS || p.IOProfile == nil {
				return errors.New(
					"chain-slot scheduling requires a periodic snapshot action",
				)
			}
		} else if a.AtNS < 0 || a.AtNS <= previous ||
			a.MaximumLatenessNS <= 0 || a.AtNS >= p.MeasurementNS ||
			a.TimeoutNS > p.MeasurementNS-a.AtNS {
			return errors.New(
				"incomplete, unordered or out-of-window lifecycle action",
			)
		}
		if _, ok := seen[a.ID]; ok {
			return errors.New("duplicate lifecycle action identity")
		}
		var node *ExperimentNode
		for i := range p.Nodes {
			if p.Nodes[i].Process.Name == a.Node {
				node = &p.Nodes[i]
			}
		}
		if node == nil || node.Mode != "managed" || !node.Endpoint.IsDingo ||
			!node.Eligible ||
			!node.RequireNative {
			return errors.New(
				"lifecycle actions require an eligible managed Dingo with complete native recording",
			)
		}
		u, err := url.Parse(a.BarkURL)
		if err != nil || u.Scheme != "http" || u.Hostname() == "" ||
			u.Port() == "" ||
			u.User != nil ||
			u.RawQuery != "" ||
			u.Fragment != "" ||
			(u.Path != "" && u.Path != "/") {
			return errors.New(
				"lifecycle action requires an explicit local plaintext Bark endpoint",
			)
		}
		switch a.Kind {
		case "snapshot":
			rel, err := filepath.Rel(p.ArtifactDirectory, a.SnapshotDirectory)
			if err != nil || !filepath.IsAbs(a.SnapshotDirectory) ||
				rel == "." ||
				rel == ".." ||
				filepath.IsAbs(rel) ||
				strings.HasPrefix(rel, ".."+string(os.PathSeparator)) ||
				a.SnapshotFrom != "" {
				return errors.New(
					"snapshot payloads must be isolated inside this trial",
				)
			}
			for _, n := range p.Nodes {
				stateRel, err := filepath.Rel(
					n.Process.StateDirectory,
					a.SnapshotDirectory,
				)
				if err != nil || stateRel == "." ||
					(stateRel != ".." && !strings.HasPrefix(stateRel, ".."+string(os.PathSeparator))) {
					return errors.New(
						"snapshot directory overlaps daemon state",
					)
				}
				inverse, err := filepath.Rel(
					a.SnapshotDirectory,
					n.Process.StateDirectory,
				)
				if err != nil || inverse == "." ||
					(inverse != ".." && !strings.HasPrefix(inverse, ".."+string(os.PathSeparator))) {
					return errors.New(
						"snapshot directory overlaps daemon state",
					)
				}
			}
		case "restore":
			source, ok := seen[a.SnapshotFrom]
			if !ok || source.Kind != "snapshot" || source.Node != a.Node ||
				source.BarkURL != a.BarkURL || source.EverySlots != 0 ||
				a.SnapshotDirectory != "" {
				return errors.New(
					"restore requires an earlier verified snapshot of the same managed node",
				)
			}
		case "restart":
			if a.SnapshotFrom != "" || a.SnapshotDirectory != "" {
				return errors.New("restart cannot imply a snapshot operation")
			}
		default:
			return errors.New("unsupported lifecycle action")
		}
		if p.Peer != nil && a.Kind != "snapshot" &&
			a.AtNS <= p.Peer.DurationNS {
			return errors.New(
				"managed disruption must follow the external corpus peer's complete offer window",
			)
		}
		seen[a.ID] = a
		if !slotSchedule {
			previous = a.AtNS
		}
	}
	if hasFixed && hasSlotSchedule {
		return errors.New(
			"fixed lifecycle actions cannot overlap chain-slot snapshot schedules",
		)
	}
	return p.validateProfileSnapshotActions()
}

func (p NetworkExperiment) validateProfileSnapshotActions() error {
	if p.IOProfile == nil {
		return nil
	}
	policy, err := p.IOProfile.SnapshotPolicy()
	if err != nil {
		return err
	}
	requireSchedule := policy.Mode == experiment.IOProfileSnapshotsScheduled
	for _, node := range p.Nodes {
		if !node.Eligible || !node.Endpoint.IsDingo {
			continue
		}
		matched := 0
		for _, action := range p.Actions {
			if action.Node != node.Process.Name || action.Kind != "snapshot" {
				continue
			}
			if policy.Mode != experiment.IOProfileSnapshotsScheduled ||
				action.AtSlot == nil || *action.AtSlot != policy.OffsetSlots ||
				action.EverySlots != policy.IntervalSlots {
				return errors.New(
					"dingo snapshot action differs from the resolved IO chain-slot policy",
				)
			}
			matched++
		}
		if requireSchedule && matched != 1 {
			return errors.New(
				"dingo node lacks its resolved IO chain-slot snapshot schedule",
			)
		}
		if !requireSchedule && matched != 0 {
			return errors.New(
				"IO snapshot schedule cannot fire inside the measured slot window",
			)
		}
	}
	return nil
}

type actionSnapshot struct {
	id       string
	manifest lifecycle.Manifest
}

type networkActions struct {
	sampling  *experiment.SamplingDisruptions
	plan      NetworkExperiment
	journal   *experiment.Journal
	processes map[string]*experiment.Process
	native    map[string]*experiment.NativeCapture
	bodies    *BodyCollector
	snapshots map[string]actionSnapshot
	retained  map[string][]string
	peerDone  <-chan error
	selected  *ChainGroup
	mu        sync.Mutex
}

func (r *networkActions) run(ctx context.Context, start time.Time) error {
	r.snapshots = make(map[string]actionSnapshot)
	r.retained = make(map[string][]string)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	results := make(chan error, len(r.plan.Actions))
	schedules := 0
	fixed := make([]NetworkAction, 0, len(r.plan.Actions))
	for _, action := range r.plan.Actions {
		if action.EverySlots == 0 {
			fixed = append(fixed, action)
			continue
		}
		schedules++
		go func() {
			err := r.runSlotSchedule(ctx, action)
			if err != nil {
				cancel(err)
			}
			results <- err
		}()
	}
	var fixedErr error
	for _, a := range fixed {
		if fixedErr = r.runFixedAction(ctx, start, a); fixedErr != nil {
			cancel(fixedErr)
			break
		}
	}
	for range schedules {
		fixedErr = errors.Join(fixedErr, <-results)
	}
	return fixedErr
}

func (r *networkActions) runFixedAction(
	ctx context.Context,
	start time.Time,
	a NetworkAction,
) error {
	scheduled := start.Add(time.Duration(a.AtNS))
	if err := waitExperimentTime(ctx, scheduled); err != nil {
		return err
	}
	began := time.Now()
	if err := r.journal.Append(a.Node, 0, "action.start", began, map[string]any{"action": a, "scheduled": scheduled.UTC(), "lateness_ns": began.Sub(scheduled).Nanoseconds()}); err != nil {
		return err
	}
	deadline := began.Add(time.Duration(a.TimeoutNS))
	if end := start.Add(time.Duration(r.plan.MeasurementNS)); end.Before(
		deadline,
	) {
		deadline = end
	}
	actionCtx, cancel := context.WithDeadline(ctx, deadline)
	err := r.execute(actionCtx, a, began.Sub(scheduled), nil)
	cancel()
	ended := time.Now()
	text := ""
	if err != nil {
		text = err.Error()
	}
	writeErr := r.journal.Append(
		a.Node,
		0,
		"action.end",
		ended,
		map[string]any{
			"id":          a.ID,
			"duration_ns": ended.Sub(began).Nanoseconds(),
			"complete":    err == nil,
			"error":       text,
		},
	)
	return errors.Join(err, writeErr)
}

func (r *networkActions) runSlotSchedule(
	ctx context.Context,
	template NetworkAction,
) error {
	if r.selected == nil {
		return errors.New("chain-slot snapshot schedule lacks selected-chain observers")
	}
	for slot := *template.AtSlot; ; {
		evidence, err := r.awaitSnapshotSlot(ctx, template.Node, slot)
		if err != nil {
			if ctx.Err() != nil {
				chain := r.selected.Chain(template.Node)
				if chain != nil && chain.Snapshot().Tip.SlotNumber < slot {
					err = nil
				}
			}
			return err
		}
		action := template
		action.ID = fmt.Sprintf("%s-slot-%d", template.ID, slot)
		action.AtSlot = &slot
		began := time.Now()
		if err = r.journal.Append(
			action.Node,
			0,
			"action.start",
			began,
			map[string]any{
				"action":                  action,
				"scheduled_chain_slot":    slot,
				"selected_chain_evidence": evidence,
				"selected_chain_cluster":  r.selected.Snapshots(),
			},
		); err != nil {
			return err
		}
		actionCtx, cancel := context.WithTimeout(
			ctx,
			time.Duration(action.TimeoutNS),
		)
		err = r.execute(actionCtx, action, 0, &evidence)
		cancel()
		ended := time.Now()
		text := ""
		if err != nil {
			text = err.Error()
		}
		writeErr := r.journal.Append(
			action.Node,
			0,
			"action.end",
			ended,
			map[string]any{
				"id":                   action.ID,
				"scheduled_chain_slot": slot,
				"duration_ns":          ended.Sub(began).Nanoseconds(),
				"complete":             err == nil,
				"error":                text,
			},
		)
		if err = errors.Join(err, writeErr); err != nil {
			return err
		}
		if ^uint64(0)-slot < template.EverySlots {
			return errors.New("chain-slot snapshot schedule overflows")
		}
		slot += template.EverySlots
	}
}

func (r *networkActions) awaitSnapshotSlot(
	ctx context.Context,
	node string,
	slot uint64,
) (ChainSnapshot, error) {
	chain := r.selected.Chain(node)
	if chain == nil {
		return ChainSnapshot{}, errors.New(
			"snapshot chain slot lacks its node observer",
		)
	}
	if snapshot := chain.Snapshot(); snapshot.Tip.SlotNumber >= slot {
		return ChainSnapshot{}, errors.New(
			"snapshot chain slot was reached before its action was armed",
		)
	}
	var evidence ChainSnapshot
	err := chain.Await(ctx, "snapshot chain slot", func(
		snapshot ChainSnapshot,
	) bool {
		if !snapshotSlotReached(slot, snapshot) {
			return false
		}
		evidence = snapshot
		return true
	})
	return evidence, err
}

func snapshotSlotReached(slot uint64, snapshot ChainSnapshot) bool {
	return snapshot.Connected && snapshot.Tip.SlotNumber >= slot
}

func (r *networkActions) record(
	node, kind string,
	message proto.Message,
) error {
	raw, err := protojson.Marshal(message)
	if err != nil {
		return err
	}
	return r.journal.Append(node, 0, kind, time.Now(), json.RawMessage(raw))
}

func (r *networkActions) execute(
	ctx context.Context,
	a NetworkAction,
	late time.Duration,
	slotEvidence *ChainSnapshot,
) error {
	if a.AtSlot == nil &&
		(late < 0 || late > time.Duration(a.MaximumLatenessNS)) {
		return errors.New(
			"lifecycle action missed its declared scheduling bound",
		)
	}
	if a.Kind != "snapshot" && r.peerDone != nil {
		select {
		case err := <-r.peerDone:
			if err != nil {
				return err
			}
		default:
			return errors.New(
				"external corpus peer did not finish before managed disruption",
			)
		}
	}
	process := r.processes[a.Node]
	if process == nil {
		return errors.New("lifecycle process is not owned")
	}
	u, err := url.Parse(a.BarkURL)
	if err != nil {
		return err
	}
	if err = errors.Join(process.Alive(), process.VerifyState(), process.VerifyEndpoint(ctx, u.Host)); err != nil {
		return err
	}
	var node ExperimentNode
	for _, n := range r.plan.Nodes {
		if n.Process.Name == a.Node {
			node = n
		}
	}
	conn, err := nodeparity.Dial(ctx, node.NtC, r.plan.NetworkMagic)
	if err != nil {
		return err
	}
	capacity, size, count, sizesErr := conn.LocalTxMonitor().Client.GetSizes()
	closeErr := conn.Close(context.WithoutCancel(ctx))
	if err = errors.Join(sizesErr, closeErr); err != nil {
		return err
	}
	if err = r.journal.Append(a.Node, 0, "action.mempool", time.Now(), map[string]any{"id": a.ID, "capacity_bytes": capacity, "size_bytes": size, "transactions": count}); err != nil {
		return err
	}
	if count < a.MinimumMempool {
		return errors.New(
			"lifecycle action did not reach its declared loaded mempool",
		)
	}
	transport := &http.Transport{}
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	transport.Protocols.SetUnencryptedHTTP2(true)
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	database := dbconnect.NewDatabaseServiceClient(client, a.BarkURL)
	switch a.Kind {
	case "snapshot":
		response, err := database.CreateSnapshot(
			ctx,
			connect.NewRequest(&db.CreateSnapshotRequest{Name: a.ID}),
		)
		if err != nil {
			return err
		}
		if err = r.record(a.Node, "snapshot.accepted", response.Msg); err != nil {
			return err
		}
		id := response.Msg.GetSnapshotId()
		if id == "" || filepath.Base(id) != id || id == "." || id == ".." {
			return errors.New("invalid snapshot identity")
		}
		if err = r.awaitOperation(ctx, a.Node, database, response.Msg.GetOperationId()); err != nil {
			return err
		}
		verify, err := database.VerifySnapshot(
			ctx,
			connect.NewRequest(&db.VerifySnapshotRequest{SnapshotId: id}),
		)
		if err != nil {
			return err
		}
		if err = r.record(a.Node, "snapshot.verify.accepted", verify.Msg); err != nil {
			return err
		}
		if err = r.awaitOperation(ctx, a.Node, database, verify.Msg.GetOperationId()); err != nil {
			return err
		}
		directory := filepath.Join(a.SnapshotDirectory, id)
		manifest, err := lifecycle.ReadManifest(directory)
		if err != nil {
			return err
		}
		digest, err := experiment.FileSHA256(
			filepath.Join(directory, lifecycle.ManifestFileName),
		)
		if err != nil {
			return err
		}
		if len(manifest.TipHash) != 32 || manifest.TipBlockNumber == 0 {
			return errors.New("snapshot has no complete ledger point")
		}
		var triggerChainSlot *uint64
		if slotEvidence != nil {
			slot := slotEvidence.Tip.SlotNumber
			triggerChainSlot = &slot
		}
		if err = r.journal.Append(a.Node, 0, "snapshot.verified", time.Now(), map[string]any{
			"id": a.ID, "manifest": manifest, "manifest_sha256": digest,
			"scheduled_chain_slot": a.AtSlot,
			"trigger_chain_slot":   triggerChainSlot,
			"completion_boundary":  "dingo_durable_manifest_verified",
		}); err != nil {
			return err
		}
		r.mu.Lock()
		r.snapshots[a.ID] = actionSnapshot{id: id, manifest: manifest}
		r.mu.Unlock()
		if a.AtSlot != nil {
			policy, policyErr := r.plan.IOProfile.SnapshotPolicy()
			if policyErr != nil {
				return policyErr
			}
			if err = r.applySnapshotRetention(
				ctx,
				a.Node,
				database,
				id,
				policy.Retention,
			); err != nil {
				return err
			}
		}
		return r.comparePoint(ctx, node, manifest)
	case "restore":
		r.mu.Lock()
		snapshot, ok := r.snapshots[a.SnapshotFrom]
		r.mu.Unlock()
		if !ok {
			return errors.New("snapshot was not verified")
		}
		generation, err := r.bodies.BeginDisruption(ctx, a.Node)
		if err != nil {
			return err
		}
		endSampling, err := r.sampling.Begin(a.Node, a.ID)
		if err != nil {
			return err
		}
		defer endSampling()
		response, err := database.Restore(
			ctx,
			connect.NewRequest(&db.RestoreRequest{SnapshotId: snapshot.id}),
		)
		if err != nil {
			return err
		}
		if err = r.record(a.Node, "restore.accepted", response.Msg); err != nil {
			return err
		}
		if err = r.awaitOperation(ctx, a.Node, database, response.Msg.GetOperationId()); err != nil {
			return err
		}
		if err = r.comparePoint(ctx, node, snapshot.manifest); err != nil {
			return err
		}
		if err = errors.Join(process.Alive(), process.VerifyState(), process.VerifyEndpoint(ctx, node.Endpoint.Address), process.VerifyEndpoint(ctx, node.NtC)); err != nil {
			return err
		}
		return r.bodies.EndDisruption(a.Node, generation)
	case "restart":
		capture := r.native[a.Node]
		if capture == nil {
			return errors.New("restart lacks a native source capture")
		}
		old := capture.SourceIDs()
		if len(old) == 0 {
			return errors.New("restart lacks a native source lifetime")
		}
		generation, err := r.bodies.BeginDisruption(ctx, a.Node)
		if err != nil {
			return err
		}
		endSampling, err := r.sampling.Begin(a.Node, a.ID)
		if err != nil {
			return err
		}
		defer endSampling()
		service := lcconnect.NewLifecycleServiceClient(client, a.BarkURL)
		response, err := service.Restart(
			ctx,
			connect.NewRequest(
				&lc.RestartRequest{
					GracefulTimeout: durationpb.New(time.Duration(a.TimeoutNS)),
				},
			),
		)
		if err != nil {
			return err
		}
		if err = r.record(a.Node, "restart.accepted", response.Msg); err != nil {
			return err
		}
		for {
			fresh := capture.SourceIDs()
			changed := false
			for _, id := range fresh {
				if !slices.Contains(old, id) {
					changed = true
				}
			}
			if changed {
				if err = process.Alive(); err != nil {
					return err
				}
				status, statusErr := service.GetStatus(
					ctx,
					connect.NewRequest(&lc.GetStatusRequest{}),
				)
				if statusErr == nil &&
					status.Msg.GetState() == lc.LifecycleState_LIFECYCLE_STATE_RUNNING {
					if err = r.record(a.Node, "restart.ready", status.Msg); err != nil {
						return err
					}
					if err = errors.Join(process.VerifyState(), process.VerifyEndpoint(ctx, node.Endpoint.Address), process.VerifyEndpoint(ctx, node.NtC)); err != nil {
						return err
					}
					if err = r.journal.Append(a.Node, 0, "restart.native_lifetimes", time.Now(), map[string]any{"before": old, "after": fresh, "process_identity": process.Identity}); err != nil {
						return err
					}
					return r.bodies.EndDisruption(a.Node, generation)
				}
				if statusErr != nil {
					if err = r.journal.Append(a.Node, 0, "restart.status_unavailable", time.Now(), map[string]any{"error": statusErr.Error()}); err != nil {
						return err
					}
				}
			}
			if err = waitExperimentTime(ctx, time.Now().Add(20*time.Millisecond)); err != nil {
				return err
			}
		}
	}
	return errors.New("unsupported lifecycle action")
}

func (r *networkActions) applySnapshotRetention(
	ctx context.Context,
	node string,
	database dbconnect.DatabaseServiceClient,
	id string,
	keep uint64,
) error {
	if keep == 0 {
		return errors.New("scheduled snapshot retention is zero")
	}
	r.mu.Lock()
	retained := append(r.retained[node], id)
	r.retained[node] = retained
	if uint64(len(retained)) <= keep {
		r.mu.Unlock()
		return nil
	}
	remove := retained[0]
	r.retained[node] = retained[1:]
	r.mu.Unlock()
	response, err := database.DeleteSnapshot(
		ctx,
		connect.NewRequest(&db.DeleteSnapshotRequest{SnapshotId: remove}),
	)
	if err != nil {
		return err
	}
	return r.record(node, "snapshot.retention.deleted", response.Msg)
}

func (r *networkActions) awaitOperation(
	ctx context.Context,
	node string,
	client dbconnect.DatabaseServiceClient,
	id string,
) error {
	if id == "" {
		return errors.New("asynchronous operation lacks identity")
	}
	previous := db.OperationStatus_OPERATION_STATUS_UNSPECIFIED
	for {
		response, err := client.GetSnapshotStatus(
			ctx,
			connect.NewRequest(&db.GetSnapshotStatusRequest{OperationId: id}),
		)
		if err != nil {
			return err
		}
		progress := response.Msg.GetProgress()
		if progress == nil || progress.GetOperationId() != id {
			return errors.New("asynchronous progress identity mismatch")
		}
		if previous != progress.GetStatus() {
			if err = r.record(node, "database.operation", response.Msg); err != nil {
				return err
			}
			previous = progress.GetStatus()
		}
		switch progress.GetStatus() {
		case db.OperationStatus_OPERATION_STATUS_COMPLETED:
			if progress.GetCompletedAt() == nil {
				return errors.New(
					"completed asynchronous operation lacks completion time",
				)
			}
			return nil
		case db.OperationStatus_OPERATION_STATUS_PENDING,
			db.OperationStatus_OPERATION_STATUS_RUNNING:
		case db.OperationStatus_OPERATION_STATUS_FAILED,
			db.OperationStatus_OPERATION_STATUS_CANCELLED:
			return fmt.Errorf(
				"database operation %s: %s",
				id,
				progress.GetMessage(),
			)
		case db.OperationStatus_OPERATION_STATUS_UNSPECIFIED:
			return errors.New("unspecified asynchronous operation status")
		default:
			return errors.New("unknown asynchronous operation status")
		}
		if err = waitExperimentTime(ctx, time.Now().Add(20*time.Millisecond)); err != nil {
			return err
		}
	}
}

func (r *networkActions) comparePoint(
	ctx context.Context,
	node ExperimentNode,
	manifest lifecycle.Manifest,
) error {
	point := pcommon.NewPoint(manifest.TipSlot, manifest.TipHash)
	var reference *nodeparity.Snapshot
	var local *nodeparity.Snapshot
	for _, candidate := range r.plan.Nodes {
		if candidate.Process.Name != node.Process.Name &&
			!candidate.Endpoint.IsReference {
			continue
		}
		conn, err := nodeparity.Dial(ctx, candidate.NtC, r.plan.NetworkMagic)
		if err != nil {
			return err
		}
		_, _, waitErr := awaitAppliedMinimum(ctx, conn, manifest.TipBlockNumber)
		var snapshot *nodeparity.Snapshot
		if waitErr == nil {
			snapshot, err = nodeparity.QuerySnapshot(conn, &point)
		}
		closeErr := conn.Close(context.WithoutCancel(ctx))
		if err = errors.Join(waitErr, err, closeErr); err != nil {
			return err
		}
		recording, err := recordLedgerSnapshot(snapshot)
		if err != nil {
			return err
		}
		if err = r.journal.Append(candidate.Process.Name, 0, "snapshot.ledger", time.Now(), map[string]any{"point_hash": hex.EncodeToString(manifest.TipHash), "point_slot": manifest.TipSlot, "snapshot": recording}); err != nil {
			return err
		}
		if candidate.Endpoint.IsReference {
			reference = snapshot
		} else {
			local = snapshot
		}
	}
	if reference == nil || local == nil {
		return errors.New(
			"snapshot correctness lacks independent ledger snapshots",
		)
	}
	if diff := nodeparity.DiffSnapshots(local, reference); !diff.Empty() {
		return fmt.Errorf(
			"snapshot ledger differs from reference: %v",
			diff.Lines(),
		)
	}
	return nil
}
