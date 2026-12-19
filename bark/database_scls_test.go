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

package bark

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"
	databasev1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledgerstate"
	"github.com/blinklabs-io/go-scls"
	"github.com/blinklabs-io/gouroboros/cbor"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func sumSalt(salt []byte) byte {
	var n byte
	for _, b := range salt {
		n += b
	}
	return n
}

// seedSCLSUtxoSet writes the live UTxO set a node keeps beside dataDir: one
// output at a tip whose newest epoch row is in era.
func seedSCLSUtxoSet(t *testing.T, dataDir string, era int, salt ...byte) {
	t.Helper()
	store, err := badgerutxo.Open(badgerutxo.DirFor(dataDir))
	require.NoError(t, err)
	tip := ocommon.Point{Slot: 77, Hash: bytes.Repeat([]byte{9}, 32)}
	addr := append([]byte{0x61}, bytes.Repeat([]byte{1}, 28)...)
	txOut, err := cbor.Encode([]any{addr, uint64(5)})
	require.NoError(t, err)
	require.NoError(t, store.Bootstrap(
		ocommon.Point{Slot: 1, Hash: bytes.Repeat([]byte{8}, 32)},
		func(func(badgerutxo.Output) error) error { return nil },
	))
	_, err = store.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
		Changes: []badgerutxo.Change{{
			Point: tip,
			Added: []badgerutxo.Output{{
				Ref:  badgerutxo.NewRef(bytes.Repeat([]byte{2 + sumSalt(salt)}, 32), 3),
				Cbor: txOut,
			}},
		}},
		Epochs: []badgerutxo.EpochRow{
			{Epoch: 0, Era: uint64(era), Value: []byte{0}},
		},
	})
	require.NoError(t, err)
	require.NoError(t, store.Close())
}

// awaitSnapshotOperation drives a CreateSnapshot call to a terminal state and
// returns the creation response, the final status response and its progress.
func awaitSnapshotOperation(
	t *testing.T,
	h *databaseServiceHandler,
	req *databasev1alpha1.CreateSnapshotRequest,
) (
	*databasev1alpha1.CreateSnapshotResponse,
	*databasev1alpha1.GetSnapshotStatusResponse,
) {
	t.Helper()
	createResp, err := h.CreateSnapshot(
		context.Background(), connect.NewRequest(req),
	)
	require.NoError(t, err)
	var status *databasev1alpha1.GetSnapshotStatusResponse
	waitForOperationStatus(
		t,
		func() *databasev1alpha1.OperationProgress {
			resp, err := h.GetSnapshotStatus(
				context.Background(),
				connect.NewRequest(&databasev1alpha1.GetSnapshotStatusRequest{
					OperationId: createResp.Msg.GetOperationId(),
				}),
			)
			require.NoError(t, err)
			status = resp.Msg
			return resp.Msg.GetProgress()
		},
	)
	return createResp.Msg, status
}

func listSnapshotFormats(
	t *testing.T,
	h *databaseServiceHandler,
) map[string]databasev1alpha1.SnapshotFormat {
	t.Helper()
	resp, err := h.ListSnapshots(
		context.Background(),
		connect.NewRequest(&databasev1alpha1.ListSnapshotsRequest{}),
	)
	require.NoError(t, err)
	formats := map[string]databasev1alpha1.SnapshotFormat{}
	for _, info := range resp.Msg.GetSnapshots() {
		formats[info.GetSnapshotId()] = info.GetFormat()
	}
	return formats
}

func awaitVerify(
	t *testing.T,
	h *databaseServiceHandler,
	id string,
) *databasev1alpha1.OperationProgress {
	t.Helper()
	resp, err := h.VerifySnapshot(
		context.Background(),
		connect.NewRequest(
			&databasev1alpha1.VerifySnapshotRequest{SnapshotId: id},
		),
	)
	require.NoError(t, err)
	return waitForOperationStatus(
		t,
		func() *databasev1alpha1.OperationProgress {
			op, err := h.lookupOperation(resp.Msg.GetOperationId())
			require.NoError(t, err)
			return op.progress()
		},
	)
}

func TestCreateSnapshotSCLSExportsAndHandlesTheFormat(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	seedSCLSUtxoSet(t, dataDir, ledgerstate.EraConway)
	h := newTestDatabaseServiceHandler(t, nil, dataDir)

	created, status := awaitSnapshotOperation(
		t, h, &databasev1alpha1.CreateSnapshotRequest{
			Name:   "scls",
			Format: databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_SCLS,
		},
	)
	require.Equal(
		t,
		databasev1alpha1.OperationStatus_OPERATION_STATUS_COMPLETED,
		status.GetProgress().GetStatus(),
		"snapshot message: %s", status.GetProgress().GetMessage(),
	)
	require.Equal(
		t,
		databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_SCLS,
		status.GetFormat(),
	)
	require.Equal(t, created.GetSnapshotId(), status.GetSnapshotId())

	dir := filepath.Join(h.bark.config.SnapshotDir, created.GetSnapshotId())
	file, err := os.Open(filepath.Join(dir, lifecycle.SCLSFileName))
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	verified, err := scls.Verify(file, scls.VerifyFull)
	require.NoError(t, err)
	require.NotZero(t, verified.RootHash)
	require.NoFileExists(t, filepath.Join(dir, lifecycle.SCLSFileName+".partial"))
	manifest, err := lifecycle.ReadManifest(dir)
	require.NoError(t, err)
	require.Equal(t, uint64(77), manifest.TipSlot)
	require.Equal(t, "scls", manifest.Name)

	require.Equal(
		t,
		map[string]databasev1alpha1.SnapshotFormat{
			created.GetSnapshotId(): databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_SCLS,
		},
		listSnapshotFormats(t, h),
	)

	progress := awaitVerify(t, h, created.GetSnapshotId())
	require.Equal(
		t,
		databasev1alpha1.OperationStatus_OPERATION_STATUS_COMPLETED,
		progress.GetStatus(),
		"verify message: %s", progress.GetMessage(),
	)

	// A snapshot of this format is a parity export, never a restore source.
	_, err = h.Restore(
		context.Background(),
		connect.NewRequest(&databasev1alpha1.RestoreRequest{
			SnapshotId: created.GetSnapshotId(),
		}),
	)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))

	_, err = h.DeleteSnapshot(
		context.Background(),
		connect.NewRequest(&databasev1alpha1.DeleteSnapshotRequest{
			SnapshotId: created.GetSnapshotId(),
		}),
	)
	require.NoError(t, err)
	require.NoDirExists(t, dir)
	require.Empty(t, listSnapshotFormats(t, h))
}

func TestVerifySnapshotSCLSDetectsACorruptedExport(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	seedSCLSUtxoSet(t, dataDir, ledgerstate.EraConway)
	h := newTestDatabaseServiceHandler(t, nil, dataDir)
	created, status := awaitSnapshotOperation(
		t, h, &databasev1alpha1.CreateSnapshotRequest{
			Format: databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_SCLS,
		},
	)
	require.Equal(
		t,
		databasev1alpha1.OperationStatus_OPERATION_STATUS_COMPLETED,
		status.GetProgress().GetStatus(),
	)
	path := filepath.Join(
		h.bark.config.SnapshotDir, created.GetSnapshotId(),
		lifecycle.SCLSFileName,
	)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	data[len(data)/2] ^= 0xff
	require.NoError(t, os.WriteFile(path, data, 0o600))

	progress := awaitVerify(t, h, created.GetSnapshotId())
	require.Equal(
		t,
		databasev1alpha1.OperationStatus_OPERATION_STATUS_FAILED,
		progress.GetStatus(),
	)
}

func TestCreateSnapshotSCLSRefusalsLeaveNoSnapshot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		seed  func(t *testing.T, dataDir string)
		match string
	}{
		{
			name:  "no live UTxO set",
			seed:  func(*testing.T, string) {},
			match: "no live UTxO set",
		},
		{
			name: "non-Conway tip",
			seed: func(t *testing.T, dataDir string) {
				seedSCLSUtxoSet(t, dataDir, ledgerstate.EraAlonzo)
			},
			match: "only a Conway state is exported",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dataDir := t.TempDir()
			tc.seed(t, dataDir)
			h := newTestDatabaseServiceHandler(t, nil, dataDir)
			created, status := awaitSnapshotOperation(
				t, h, &databasev1alpha1.CreateSnapshotRequest{
					Format: databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_SCLS,
				},
			)
			require.Equal(
				t,
				databasev1alpha1.OperationStatus_OPERATION_STATUS_FAILED,
				status.GetProgress().GetStatus(),
			)
			require.Contains(t, status.GetProgress().GetMessage(), tc.match)
			require.NoDirExists(t, filepath.Join(
				h.bark.config.SnapshotDir, created.GetSnapshotId(),
			))
			require.Empty(t, listSnapshotFormats(t, h))
		})
	}
}

func TestCreateSnapshotRejectsAnUnknownFormat(t *testing.T) {
	t.Parallel()
	h := newTestDatabaseServiceHandler(t, nil, t.TempDir())
	_, err := h.CreateSnapshot(
		context.Background(),
		connect.NewRequest(&databasev1alpha1.CreateSnapshotRequest{
			Format: databasev1alpha1.SnapshotFormat(99),
		}),
	)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
}

func TestCreateSnapshotUnspecifiedAndNativeFormatsStayNative(t *testing.T) {
	t.Parallel()
	for _, format := range []databasev1alpha1.SnapshotFormat{
		databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_UNSPECIFIED,
		databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_NATIVE,
	} {
		t.Run(format.String(), func(t *testing.T) {
			t.Parallel()
			dataDir := t.TempDir()
			db := newDiskTestDB(t, dataDir)
			require.NoError(t, db.BlockCreate(testBlock(1, 0x01), nil))
			dbtest.CloseDatabase(db) //nolint:errcheck
			h := newTestDatabaseServiceHandler(t, nil, dataDir)
			created, status := awaitSnapshotOperation(
				t, h, &databasev1alpha1.CreateSnapshotRequest{Format: format},
			)
			require.Equal(
				t,
				databasev1alpha1.OperationStatus_OPERATION_STATUS_COMPLETED,
				status.GetProgress().GetStatus(),
				"snapshot message: %s", status.GetProgress().GetMessage(),
			)
			require.Equal(
				t,
				databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_NATIVE,
				status.GetFormat(),
			)
			require.NoFileExists(t, filepath.Join(
				h.bark.config.SnapshotDir, created.GetSnapshotId(),
				lifecycle.SCLSFileName,
			))
			require.Equal(
				t,
				map[string]databasev1alpha1.SnapshotFormat{
					created.GetSnapshotId(): databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_NATIVE,
				},
				listSnapshotFormats(t, h),
			)
		})
	}
}

func TestVerifySnapshotSCLSDetectsASubstitutedValidExport(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	seedSCLSUtxoSet(t, dataDir, ledgerstate.EraConway)
	h := newTestDatabaseServiceHandler(t, nil, dataDir)
	req := &databasev1alpha1.CreateSnapshotRequest{
		Format: databasev1alpha1.SnapshotFormat_SNAPSHOT_FORMAT_SCLS,
	}
	first, _ := awaitSnapshotOperation(t, h, req)
	otherDir := t.TempDir()
	seedSCLSUtxoSet(t, otherDir, ledgerstate.EraConway, 1)
	otherHandler := newTestDatabaseServiceHandler(t, nil, otherDir)
	second, _ := awaitSnapshotOperation(t, otherHandler, req)
	other, err := os.ReadFile(filepath.Join(
		otherHandler.bark.config.SnapshotDir, second.GetSnapshotId(),
		lifecycle.SCLSFileName,
	))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(
		h.bark.config.SnapshotDir, first.GetSnapshotId(),
		lifecycle.SCLSFileName,
	), other, 0o600))
	// The substitute verifies on its own, so only the manifest's declared
	// digest can refuse it.
	require.Equal(
		t,
		databasev1alpha1.OperationStatus_OPERATION_STATUS_COMPLETED,
		awaitVerify(t, otherHandler, second.GetSnapshotId()).GetStatus(),
	)
	progress := awaitVerify(t, h, first.GetSnapshotId())
	require.Equal(
		t,
		databasev1alpha1.OperationStatus_OPERATION_STATUS_FAILED,
		progress.GetStatus(),
	)
	require.Contains(t, progress.GetMessage(), "does not match its manifest")
}
