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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	db "github.com/blinklabs-io/bark/proto/v1alpha1/database"
	dbconnect "github.com/blinklabs-io/bark/proto/v1alpha1/database/databasev1alpha1connect"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWorkloadEndpointsMustIdentifyTheirDeclaredNode(t *testing.T) {
	t.Parallel()
	p := NetworkExperiment{
		Version: 1, ID: "trial", ArtifactDirectory: "/trial",
		MeasurementNS: int64(time.Minute), ReadinessNS: int64(time.Second),
		DrainNS: int64(time.Second), StabilityBlocks: 1, BodyQueueCapacity: 1,
		HostCachePolicy: "uncontrolled", Workload: "reference", MinimumNewBlocks: 1,
		Generator: &experiment.GeneratorPlan{
			Target:   "dingo",
			Endpoint: "127.0.0.1:5101",
		},
	}
	for _, name := range []string{"dingo", "reference"} {
		port := "5101"
		if name == "reference" {
			port = "5102"
		}
		p.Nodes = append(p.Nodes, ExperimentNode{
			Process: experiment.ProcessSpec{
				Name:           name,
				StateDirectory: "/trial/" + name,
			},
			Mode: "managed", StatePolicy: "fresh", Eligible: true,
			Endpoint: NodeEndpoint{
				Name:        name,
				Address:     "127.0.0.1:" + port,
				Role:        "relay",
				IsDingo:     name == "dingo",
				IsReference: name == "reference",
			},
			NtC: "/trial/" + name + ".socket", Outcomes: &OutcomeExpectation{},
			RequiredPoint: &experiment.HeaderFact{
				Hash:   strings.Repeat("01", 32),
				Parent: strings.Repeat("02", 32),
				Slot:   1,
				Number: 1,
			},
		})
	}
	require.NoError(t, p.Validate())
	p.IOProfile = &experiment.IOProfileResolution{SourceRevision: "main"}
	require.ErrorContains(t, p.Validate(), "unknown or unpinned IO profile")
	p.IOProfile = nil
	attached := p
	attached.Nodes = append([]ExperimentNode(nil), p.Nodes...)
	attached.Nodes[1].Mode = "attach"
	attached.Nodes[1].ReferenceTxConfiguration = &experiment.ReferenceTxConfiguration{}
	require.ErrorContains(t, attached.Validate(), "sealed managed source")
	p.Generator.Endpoint = "127.0.0.1:5102"
	require.ErrorContains(t, p.Validate(), "generator endpoint")
	p.Generator = nil
	p.Workload = "corpus"
	p.Peer = &experiment.PeerPlan{
		Run:        "trial",
		DurationNS: int64(time.Second),
		Roles: []experiment.PeerRole{
			{
				ID:       "txpeer",
				Kind:     "txpeer",
				Target:   "dingo",
				Endpoint: "127.0.0.1:5101",
			},
		},
	}
	require.NoError(t, p.Validate())
	p.Peer.Roles[0].Endpoint = "127.0.0.1:5102"
	require.ErrorContains(t, p.Validate(), "peer endpoint")
	p.Peer.Roles[0].Kind = "upstream"
	require.NoError(
		t,
		p.Validate(),
		"upstream roles listen for the target's outgoing connection",
	)
}

func TestActionPlanRejectsUnownedDisruptionsAndIncompleteSchedules(
	t *testing.T,
) {
	t.Parallel()
	plan := NetworkExperiment{
		ArtifactDirectory: "/trial",
		MeasurementNS:     int64(time.Minute),
		Nodes: []ExperimentNode{
			{
				Process: experiment.ProcessSpec{
					Name:           "node",
					StateDirectory: "/trial/state",
				},
				Mode:          "managed",
				Eligible:      true,
				RequireNative: true,
				Endpoint:      NodeEndpoint{IsDingo: true},
			},
		},
		Actions: []NetworkAction{
			{
				ID:                "snapshot",
				Node:              "node",
				Kind:              "snapshot",
				AtNS:              int64(time.Second),
				TimeoutNS:         int64(10 * time.Second),
				MaximumLatenessNS: int64(time.Second),
				BarkURL:           "http://127.0.0.1:3333",
				SnapshotDirectory: "/trial/snapshots",
			},
		},
	}
	require.NoError(t, plan.validateActions())
	plan.Nodes[0].Mode = "attach"
	require.ErrorContains(t, plan.validateActions(), "managed")
	plan.Nodes[0].Mode = "managed"
	plan.Actions[0].SnapshotDirectory = "/trial/state/nested"
	require.ErrorContains(t, plan.validateActions(), "overlaps")
	plan.Actions[0].SnapshotDirectory = "/trial/snapshots"
	plan.Actions = append(
		plan.Actions,
		NetworkAction{
			ID:                "restore",
			Node:              "node",
			Kind:              "restore",
			AtNS:              int64(20 * time.Second),
			TimeoutNS:         int64(10 * time.Second),
			MaximumLatenessNS: int64(time.Second),
			BarkURL:           "http://127.0.0.1:3333",
			SnapshotFrom:      "snapshot",
		},
	)
	require.NoError(t, plan.validateActions())
	plan.Actions[1].SnapshotFrom = "unknown"
	require.ErrorContains(t, plan.validateActions(), "earlier verified")
}

type actionOperationServer struct {
	dbconnect.UnimplementedDatabaseServiceHandler
	calls    atomic.Int32
	terminal db.OperationStatus
}

func (s *actionOperationServer) GetSnapshotStatus(
	_ context.Context,
	req *connect.Request[db.GetSnapshotStatusRequest],
) (*connect.Response[db.GetSnapshotStatusResponse], error) {
	status := db.OperationStatus_OPERATION_STATUS_RUNNING
	if s.calls.Add(1) > 1 {
		status = s.terminal
	}
	progress := &db.OperationProgress{
		OperationId: req.Msg.GetOperationId(),
		Status:      status,
		Message:     "operation result",
	}
	if status == db.OperationStatus_OPERATION_STATUS_COMPLETED {
		progress.CompletedAt = timestamppb.Now()
	}
	return connect.NewResponse(
		&db.GetSnapshotStatusResponse{Progress: progress},
	), nil
}

func TestActionWaitsForAsynchronousCompletionAndRejectsFailure(t *testing.T) {
	t.Parallel()
	for _, terminal := range []db.OperationStatus{db.OperationStatus_OPERATION_STATUS_COMPLETED, db.OperationStatus_OPERATION_STATUS_FAILED, db.OperationStatus_OPERATION_STATUS_CANCELLED} {
		t.Run(terminal.String(), func(t *testing.T) {
			handler := &actionOperationServer{terminal: terminal}
			path, service := dbconnect.NewDatabaseServiceHandler(handler)
			mux := http.NewServeMux()
			mux.Handle(path, service)
			server := httptest.NewServer(mux)
			defer server.Close()
			journal, file, err := experiment.OpenJournal(
				filepath.Join(t.TempDir(), "events.jsonl"),
			)
			require.NoError(t, err)
			defer file.Close() //nolint:errcheck
			runner := &networkActions{journal: journal}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err = runner.awaitOperation(
				ctx,
				"node",
				dbconnect.NewDatabaseServiceClient(server.Client(), server.URL),
				"operation",
			)
			require.Equal(
				t,
				int32(2),
				handler.calls.Load(),
				"an accepted/running operation is not complete",
			)
			if terminal == db.OperationStatus_OPERATION_STATUS_COMPLETED {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "operation result")
			}
			require.NoError(t, journal.Finish(nil))
		})
	}
}

func TestDisruptionGatePreservesSourceAndGenerationOwnership(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	connection, cancelConnection := context.WithCancel(ctx)
	ready := make(chan struct{})
	close(ready)
	source := &bodySource{
		generation:        1,
		ready:             ready,
		connectionContext: connection,
		cancelConnection:  cancelConnection,
	}
	collector := &BodyCollector{
		sources: map[string]*bodySource{"node": source},
		ctx:     ctx,
		journal: experiment.NewJournal(io.Discard),
	}
	generation, err := collector.BeginDisruption(ctx, "node")
	require.NoError(t, err)
	require.ErrorIs(t, connection.Err(), context.Canceled)
	gate, next := source.ready, source.connectionContext
	require.NoError(t, next.Err())
	select {
	case <-gate:
		t.Fatal("disrupted source released before node readiness")
	default:
	}
	_, err = collector.BeginDisruption(ctx, "node")
	require.Error(t, err)
	require.Error(t, collector.EndDisruption("node", generation-1))
	require.NoError(t, collector.EndDisruption("node", generation))
	select {
	case <-gate:
	default:
		t.Fatal("ready source did not release queued work")
	}
	require.Error(t, collector.EndDisruption("node", generation))
	require.False(t, errors.Is(next.Err(), context.Canceled))
}
