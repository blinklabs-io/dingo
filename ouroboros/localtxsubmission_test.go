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

package ouroboros

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/mempool"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	gouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/connection"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	olocaltxsubmission "github.com/blinklabs-io/gouroboros/protocol/localtxsubmission"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalTxSubmissionServerSubmitTx_NonByteContentReturnsError(
	t *testing.T,
) {
	t.Parallel()

	o := &Ouroboros{
		config: OuroborosConfig{
			Logger: slog.New(slog.DiscardHandler),
		},
	}
	ctx := olocaltxsubmission.CallbackContext{
		ConnectionId: connection.NewConnectionId(
			&net.TCPAddr{},
			&net.TCPAddr{},
		),
	}
	tx := olocaltxsubmission.MsgSubmitTxTransaction{
		EraId: uint16(gledger.EraIdConway),
		Raw: cbor.Tag{
			Number:  24,
			Content: "not-bytes",
		},
	}

	require.NotPanics(t, func() {
		err := o.localtxsubmissionServerSubmitTx(ctx, tx)
		require.Error(t, err)
		var reason cborRejectReason
		require.NotErrorAs(t, err, &reason,
			"a framing fault must not be encoded as a ledger rejection")
	})
}

func TestLocalTxSubmissionRejectReason_ConwayGenericUsesMempoolFailure(
	t *testing.T,
) {
	t.Parallel()

	err := newLocalTxSubmissionRejectReason(
		gledger.EraIdConway,
		errors.New("generic rejection"),
	)
	var reason cborRejectReason
	require.ErrorAs(t, err, &reason)
	wire, marshalErr := reason.MarshalCBOR()
	require.NoError(t, marshalErr)
	expected, decodeErr := hex.DecodeString(
		"8182068182077167656e657269632072656a656374696f6e",
	)
	require.NoError(t, decodeErr)
	assert.Equal(t, expected, wire)
}

type submittedEraTestError struct {
	era uint
	err error
}

func (e submittedEraTestError) Error() string       { return e.err.Error() }
func (e submittedEraTestError) Unwrap() error       { return e.err }
func (e submittedEraTestError) SubmissionEra() uint { return e.era }

func TestLocalTxSubmissionRejectReasonUsesTranslatedEra(t *testing.T) {
	t.Parallel()

	err := localTxSubmissionRejectReason(
		gledger.EraIdBabbage,
		submittedEraTestError{
			era: uint(gledger.EraIdConway),
			err: errors.New("translated validation failure"),
		},
	)
	var reason cborRejectReason
	require.ErrorAs(t, err, &reason)
	wire, marshalErr := reason.MarshalCBOR()
	require.NoError(t, marshalErr)
	assert.Contains(t, string(wire), "translated validation failure")
}

func TestLocalTxSubmissionRejectReason_ConwayStructuredFailures(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		cause  error
		assert func(*testing.T, error)
	}{
		"fee too small": {
			cause: shelley.FeeTooSmallUtxoError{
				Provided: big.NewInt(10),
				Min:      big.NewInt(20),
			},
			assert: func(t *testing.T, failure error) {
				utxo := requireConwayUtxoFailure(t, failure)
				fee, ok := utxo.Err.(*gledger.FeeTooSmallUtxo)
				require.True(t, ok)
				assert.Equal(t, uint64(20), fee.MinimumFee)
				assert.Equal(t, uint64(10), fee.SuppliedFee)
			},
		},
		"missing collateral": {
			cause: alonzo.NoCollateralInputsError{},
			assert: func(t *testing.T, failure error) {
				utxo := requireConwayUtxoFailure(t, failure)
				_, ok := utxo.Err.(*gledger.NoCollateralInputs)
				require.True(t, ok)
			},
		},
		"invalid transaction scripts succeeded": {
			cause: lcommon.UnexpectedPlutusScriptSuccessError{},
			assert: func(t *testing.T, failure error) {
				utxo := requireConwayUtxoFailure(t, failure)
				utxos, ok := utxo.Err.(*gledger.UtxosFailure)
				require.True(t, ok)
				assert.Contains(t, fmt.Sprint(utxos.Err.Value), "false")
			},
		},
		"script execution failed": {
			cause: lcommon.PlutusScriptFailedError{
				Err: testPlutusExecutionFailure{
					err:            errors.New("execution budget exhausted"),
					reconstruction: []byte("cGx1dHVzLWNvbnRleHQ="),
				},
			},
			assert: func(t *testing.T, failure error) {
				utxo := requireConwayUtxoFailure(t, failure)
				utxos, ok := utxo.Err.(*gledger.UtxosFailure)
				require.True(t, ok)
				assert.Contains(
					t,
					fmt.Sprint(utxos.Err.Value),
					"execution budget exhausted",
				)
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			reason := newLocalTxSubmissionRejectReason(
				gledger.EraIdConway,
				tc.cause,
			)
			var cborReason cborRejectReason
			require.ErrorAs(t, reason, &cborReason)
			wire, err := cborReason.MarshalCBOR()
			require.NoError(t, err)
			decoded, err := gledger.NewTxSubmitErrorFromCbor(wire)
			require.NoError(t, err)
			validation, ok := decoded.(*gledger.ShelleyTxValidationError)
			require.True(t, ok, "decoded %T from %x", decoded, wire)
			require.Len(t, validation.Err.Failures, 1)
			_, unknown := validation.Err.Failures[0].(*gledger.UnknownApplyTxFailureError)
			require.False(t, unknown)
			tc.assert(t, validation.Err.Failures[0])
		})
	}
}

type testPlutusExecutionFailure struct {
	err            error
	reconstruction []byte
}

func (e testPlutusExecutionFailure) Error() string {
	return e.err.Error()
}

func (e testPlutusExecutionFailure) Unwrap() error {
	return e.err
}

func (e testPlutusExecutionFailure) PlutusFailureReconstruction() ([]byte, error) {
	return e.reconstruction, nil
}

func TestLocalTxSubmissionRejectReason_ConwayScriptDataHashMismatchWire(
	t *testing.T,
) {
	t.Parallel()
	declared := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x11}, 32))
	computed := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x22}, 32))
	reason := newLocalTxSubmissionRejectReason(
		gledger.EraIdConway,
		&eras.ScriptIntegrityHashMismatchError{
			ProtocolMajor: 10,
			Supplied:      &declared,
			Expected:      &computed,
			Preimage:      []byte{0xa0, 0x80, 0xa0},
			Err: lcommon.ScriptDataHashMismatchError{
				Declared: declared,
				Computed: computed,
			},
		},
	)
	var cborReason cborRejectReason
	require.ErrorAs(t, reason, &cborReason)
	wire, err := cborReason.MarshalCBOR()
	require.NoError(t, err)
	expected, err := cbor.Encode([]any{[]any{
		gledger.EraIdConway,
		[]any{[]any{
			gledger.ConwayLedgerUtxowFailure,
			[]any{
				gledger.ConwayUtxowPPViewHashesDontMatch,
				// Mismatch (StrictMaybe ScriptIntegrityHash) encodes each
				// side as a zero- or one-element list.
				[]any{declared},
				[]any{computed},
			},
		}},
	}})
	require.NoError(t, err)
	assert.Equal(t, expected, wire)
}

func TestLocalTxSubmissionRejectReason_ConwayScriptIntegrityHashMismatchFromProtocolVersion11(
	t *testing.T,
) {
	t.Parallel()
	declared := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x11}, 32))
	computed := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x22}, 32))
	preimage := []byte{0xa0, 0x81, 0x18, 0x2a, 0xa0}
	mismatch := lcommon.ScriptDataHashMismatchError{
		Declared: declared,
		Computed: computed,
	}
	wire := func(t *testing.T, cause error) []byte {
		t.Helper()
		reason := newLocalTxSubmissionRejectReason(gledger.EraIdConway, cause)
		var cborReason cborRejectReason
		require.ErrorAs(t, reason, &cborReason)
		raw, err := cborReason.MarshalCBOR()
		require.NoError(t, err)
		return raw
	}
	expectedFailure := func(t *testing.T, failure any) []byte {
		t.Helper()
		raw, err := cbor.Encode([]any{[]any{
			gledger.EraIdConway,
			[]any{failure},
		}})
		require.NoError(t, err)
		return raw
	}

	t.Run("with preimage", func(t *testing.T) {
		t.Parallel()
		got := wire(t, &eras.ScriptIntegrityHashMismatchError{
			ProtocolMajor: 11,
			Supplied:      &declared,
			Expected:      &computed,
			Preimage:      preimage,
			Err:           mismatch,
		})
		// The Mismatch is one nested record here, then StrictMaybe
		// ByteString for the expected preimage.
		assert.Equal(t, expectedFailure(t, []any{
			gledger.ConwayLedgerUtxowFailure,
			[]any{
				gledger.ConwayUtxowScriptIntegrityHashMismatch,
				[]any{[]any{declared}, []any{computed}},
				[]any{preimage},
			},
		}), got)
	})
	t.Run("without preimage keeps the text", func(t *testing.T) {
		t.Parallel()
		cause := &eras.ScriptIntegrityHashMismatchError{
			ProtocolMajor: 11,
			Supplied:      &declared,
			Expected:      &computed,
			Err:           mismatch,
		}
		assert.Equal(t, expectedFailure(t, []any{
			conwayLedgerMempoolFailure,
			cause.Error(),
		}), wire(t, cause))
	})
	t.Run("without protocol version keeps the text", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, expectedFailure(t, []any{
			conwayLedgerMempoolFailure,
			mismatch.Error(),
		}), wire(t, mismatch))
	})
	t.Run("zero protocol version keeps the text", func(t *testing.T) {
		t.Parallel()
		cause := &eras.ScriptIntegrityHashMismatchError{
			Supplied: &declared,
			Expected: &computed,
			Preimage: preimage,
			Err:      mismatch,
		}
		assert.Equal(t, expectedFailure(t, []any{
			conwayLedgerMempoolFailure,
			cause.Error(),
		}), wire(t, cause))
	})
}

// An absent hash on either side of the script integrity check is a
// Mismatch whose side is the empty StrictMaybe, and an absent expected
// integrity has no preimage either.
func TestLocalTxSubmissionRejectReason_ConwayAbsentScriptIntegrityHashWire(
	t *testing.T,
) {
	t.Parallel()
	hash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x11}, 32))
	preimage := []byte{0xa0, 0x81, 0x18, 0x2a, 0xa0}
	tests := map[string]struct {
		cause    *eras.ScriptIntegrityHashMismatchError
		expected any
	}{
		"hash missing": {
			cause: &eras.ScriptIntegrityHashMismatchError{
				ProtocolMajor: 11,
				Expected:      &hash,
				Preimage:      preimage,
				Err:           lcommon.MissingScriptDataHashError{},
			},
			expected: []any{
				gledger.ConwayUtxowScriptIntegrityHashMismatch,
				[]any{[]any{}, []any{hash}},
				[]any{preimage},
			},
		},
		"hash not needed": {
			cause: &eras.ScriptIntegrityHashMismatchError{
				ProtocolMajor: 11,
				Supplied:      &hash,
				Err: lcommon.ExtraneousScriptDataHashError{
					Provided: hash,
				},
			},
			expected: []any{
				gledger.ConwayUtxowScriptIntegrityHashMismatch,
				[]any{[]any{hash}, []any{}},
				[]any{},
			},
		},
		"hash not needed before protocol version 11": {
			cause: &eras.ScriptIntegrityHashMismatchError{
				ProtocolMajor: 10,
				Supplied:      &hash,
				Err: lcommon.ExtraneousScriptDataHashError{
					Provided: hash,
				},
			},
			expected: []any{
				gledger.ConwayUtxowPPViewHashesDontMatch,
				[]any{hash},
				[]any{},
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reason := newLocalTxSubmissionRejectReason(
				gledger.EraIdConway, tc.cause,
			)
			var cborReason cborRejectReason
			require.ErrorAs(t, reason, &cborReason)
			wire, err := cborReason.MarshalCBOR()
			require.NoError(t, err)
			expected, err := cbor.Encode([]any{[]any{
				gledger.EraIdConway,
				[]any{[]any{gledger.ConwayLedgerUtxowFailure, tc.expected}},
			}})
			require.NoError(t, err)
			assert.Equal(t, expected, wire)
		})
	}
}

func TestLocalTxSubmissionRejectReason_ConwayUnrecognizedKeepsWrapperContext(
	t *testing.T,
) {
	t.Parallel()
	cause := fmt.Errorf(
		"calculating declared execution units: %w",
		errors.New("redeemer missing"),
	)
	reason := newLocalTxSubmissionRejectReason(gledger.EraIdConway, cause)
	var cborReason cborRejectReason
	require.ErrorAs(t, reason, &cborReason)
	wire, err := cborReason.MarshalCBOR()
	require.NoError(t, err)
	expected, err := cbor.Encode([]any{[]any{
		gledger.EraIdConway,
		[]any{[]any{conwayLedgerMempoolFailure, cause.Error()}},
	}})
	require.NoError(t, err)
	assert.Equal(t, expected, wire)
}

func TestLocalTxSubmissionRejectReason_ConwayWrappedJoinedFailures(
	t *testing.T,
) {
	t.Parallel()
	reason := newLocalTxSubmissionRejectReason(
		gledger.EraIdConway,
		fmt.Errorf("validate transaction: %w", errors.Join(
			shelley.FeeTooSmallUtxoError{
				Provided: big.NewInt(10),
				Min:      big.NewInt(20),
			},
			alonzo.NoCollateralInputsError{},
			errors.New("unrecognized rule failure"),
		)),
	)
	var cborReason cborRejectReason
	require.ErrorAs(t, reason, &cborReason)
	wire, err := cborReason.MarshalCBOR()
	require.NoError(t, err)
	decoded, err := gledger.NewTxSubmitErrorFromCbor(wire)
	require.NoError(t, err)
	validation, ok := decoded.(*gledger.ShelleyTxValidationError)
	require.True(t, ok)
	require.Len(t, validation.Err.Failures, 3)
	_, ok = requireConwayUtxoFailure(t, validation.Err.Failures[0]).
		Err.(*gledger.FeeTooSmallUtxo)
	require.True(t, ok)
	_, ok = requireConwayUtxoFailure(t, validation.Err.Failures[1]).
		Err.(*gledger.NoCollateralInputs)
	require.True(t, ok)
}

func requireConwayUtxoFailure(t *testing.T, failure error) *gledger.UtxoFailure {
	t.Helper()
	utxow, ok := failure.(*gledger.UtxowFailure)
	require.True(t, ok)
	utxo, ok := utxow.Err.(*gledger.UtxoFailure)
	require.True(t, ok)
	return utxo
}

func TestLocalTxSubmissionRejectReason_NilCauseIsGeneric(t *testing.T) {
	t.Parallel()

	err := newLocalTxSubmissionRejectReason(gledger.EraIdConway, nil)
	require.Error(t, err)
	var reason cborRejectReason
	require.NotErrorAs(t, err, &reason)
}

func TestLocalTxSubmissionInfrastructureErrorsStayGeneric(t *testing.T) {
	t.Parallel()

	for _, err := range []error{
		mempool.ErrNilValidator,
		fmt.Errorf("wrapped: %w", mempool.ErrMempoolStopped),
		&mempool.MempoolFullError{CurrentSize: 10, TxSize: 2, Capacity: 10},
		fmt.Errorf("validate transaction: %w", mempool.ErrPendingStateMoved),
		fmt.Errorf(
			"resolve confirmed input addresses: %w: %w",
			mempool.ErrInputResolution,
			errors.New("database is locked"),
		),
	} {
		require.True(t, isLocalTxSubmissionInfrastructureError(err))
		rejectErr := localTxSubmissionRejectReason(gledger.EraIdConway, err)
		require.EqualError(
			t,
			rejectErr,
			"local transaction submission unavailable",
		)
		var reason cborRejectReason
		require.NotErrorAs(t, rejectErr, &reason,
			"node faults must not masquerade as Conway ledger failures")
	}
	require.False(t, isLocalTxSubmissionInfrastructureError(
		errors.New("ledger validation failed"),
	))
}

func TestLocalTxSubmissionRejectReason_UnsupportedGenericIsUnrepresentable(
	t *testing.T,
) {
	t.Parallel()
	for _, era := range []uint16{
		gledger.EraIdByron,
		gledger.EraIdShelley,
		gledger.EraIdAllegra,
		gledger.EraIdMary,
		gledger.EraIdAlonzo,
		gledger.EraIdBabbage,
		255,
		256,
		257,
		65535,
	} {
		t.Run(fmt.Sprint(era), func(t *testing.T) {
			err := newLocalTxSubmissionRejectReason(
				era,
				errors.New("plain validation failure"),
			)
			var reason cborRejectReason
			require.ErrorAs(t, err, &reason)
			_, marshalErr := reason.MarshalCBOR()
			require.ErrorContains(t, marshalErr, "not representable")
		})
	}
}

func TestLocalTxSubmissionRejectReason_DijkstraMempoolFailure(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		cause    error
		expected string
	}{
		"empty inputs": {
			cause:    shelley.InputSetEmptyUtxoError{},
			expected: "818207818201820182008104",
		},
		"generic rejection": {
			cause:    errors.New("generic rejection"),
			expected: "8182078182027167656e657269632072656a656374696f6e",
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := newLocalTxSubmissionRejectReason(
				gledger.EraIdDijkstra,
				tc.cause,
			)
			var reason cborRejectReason
			require.ErrorAs(t, err, &reason)
			wire, marshalErr := reason.MarshalCBOR()
			require.NoError(t, marshalErr)
			expected, decodeErr := hex.DecodeString(tc.expected)
			require.NoError(t, decodeErr)
			assert.Equal(t, expected, wire)
		})
	}
}

func TestLocalTxSubmissionRejectReason_GenericCauseSurvivesClientDecode(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct {
		era        uint16
		failureTag int
	}{
		{era: gledger.EraIdConway, failureTag: conwayLedgerMempoolFailure},
		{era: gledger.EraIdDijkstra, failureTag: dijkstraMempoolFailure},
	} {
		reason := newLocalTxSubmissionRejectReason(
			tc.era,
			errors.New("generic rejection"),
		)
		var cborReason cborRejectReason
		require.ErrorAs(t, reason, &cborReason)
		wire, err := cborReason.MarshalCBOR()
		require.NoError(t, err)

		decoded, err := gledger.NewTxSubmitErrorFromCbor(wire)
		require.NoError(t, err)
		var validation *gledger.ShelleyTxValidationError
		require.ErrorAs(t, decoded, &validation)
		require.Len(t, validation.Err.Failures, 1)
		unknown, ok := validation.Err.Failures[0].(*gledger.UnknownApplyTxFailureError)
		require.True(t, ok)
		assert.Equal(t, uint8(tc.era), unknown.Era)
		assert.Equal(t, tc.failureTag, unknown.FailureType)
		assert.Contains(t, string(unknown.Cbor), "generic rejection",
			"the pinned client preserves the constructor payload as raw CBOR")
	}
}

func TestLocalTxSubmissionRejectReason_InputSetEmptyIsStructured(t *testing.T) {
	t.Parallel()
	fixtures := map[uint16]string{
		gledger.EraIdShelley: "81820181820082048103",
		gledger.EraIdAllegra: "81820281820082048103",
		gledger.EraIdMary:    "81820381820082048103",
		gledger.EraIdAlonzo:  "818204818200820082048103",
		gledger.EraIdBabbage: "818205818200820282018103",
		// Conway LEDGER uses UtxowFailure tag 1, unlike Shelley–Babbage tag 0.
		// cardano-ledger 2c33b4f858c0e62b300d121996a479f505d8c0e5,
		// eras/conway/impl/src/Cardano/Ledger/Conway/Rules/Ledger.hs.
		gledger.EraIdConway:   "81820681820182008104",
		gledger.EraIdDijkstra: "818207818201820182008104",
	}
	for era, fixture := range fixtures {
		t.Run(fmt.Sprint(era), func(t *testing.T) {
			t.Parallel()
			expectedWire, decodeErr := hex.DecodeString(fixture)
			require.NoError(t, decodeErr)
			for name, cause := range map[string]error{
				"value":           shelley.InputSetEmptyUtxoError{},
				"pointer":         &shelley.InputSetEmptyUtxoError{},
				"wrapped value":   fmt.Errorf("validate: %w", shelley.InputSetEmptyUtxoError{}),
				"wrapped pointer": fmt.Errorf("validate: %w", error(&shelley.InputSetEmptyUtxoError{})),
			} {
				t.Run(name, func(t *testing.T) {
					err := newLocalTxSubmissionRejectReason(era, cause)
					var reason cborRejectReason
					require.ErrorAs(t, err, &reason)
					wire, marshalErr := reason.MarshalCBOR()
					require.NoError(t, marshalErr)
					assert.Equal(t, expectedWire, wire)
					require.ErrorIs(t, err, cause)
				})
			}
		})
	}
}

func TestLocalTxSubmissionConnection_EncodeErrorClosesPeer(t *testing.T) {
	t.Parallel()

	serverPipe, clientPipe := net.Pipe()
	t.Cleanup(func() {
		_ = serverPipe.Close()
		_ = clientPipe.Close()
	})

	logger := slog.New(slog.DiscardHandler)
	serverConnCh := make(chan *gouroboros.Connection, 1)
	serverErrCh := make(chan error, 1)
	serverProtocolErrCh := make(chan error, 1)
	go func() {
		serverConn, err := gouroboros.NewConnection(
			gouroboros.WithConnection(serverPipe),
			gouroboros.WithServer(true),
			gouroboros.WithNetworkMagic(42),
			gouroboros.WithLogger(logger),
			gouroboros.WithErrorChan(serverProtocolErrCh),
			gouroboros.WithLocalTxSubmissionConfig(
				olocaltxsubmission.NewConfig(
					olocaltxsubmission.WithSubmitTxFunc(func(
						olocaltxsubmission.CallbackContext,
						olocaltxsubmission.MsgSubmitTxTransaction,
					) error {
						return newLocalTxSubmissionRejectReason(
							gledger.EraIdBabbage,
							errors.New("generic rejection"),
						)
					}),
				),
			),
		)
		if err != nil {
			serverErrCh <- err
			return
		}
		serverConnCh <- serverConn
	}()

	clientConn, err := gouroboros.NewConnection(
		gouroboros.WithConnection(clientPipe),
		gouroboros.WithNetworkMagic(42),
		gouroboros.WithLogger(logger),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = clientConn.Close(context.Background()) })

	var serverConn *gouroboros.Connection
	select {
	case err := <-serverErrCh:
		t.Fatalf("server connection setup failed: %v", err)
	case serverConn = <-serverConnCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for server connection setup")
	}
	t.Cleanup(func() { _ = serverConn.Close(context.Background()) })

	// The server's rejection cannot be encoded for Babbage. A real connection
	// must close as a consequence of that protocol error, allowing the client's
	// blocking SubmitTx call to return instead of waiting forever.
	resultCh := make(chan error, 1)
	go func() {
		resultCh <- clientConn.LocalTxSubmission().Client.SubmitTx(
			gledger.EraIdBabbage,
			[]byte{0x80},
		)
	}()
	select {
	case err := <-resultCh:
		require.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("SubmitTx did not return after rejection encoding error")
	}
	select {
	case err := <-serverProtocolErrCh:
		require.ErrorContains(t, err, "not representable")
	case <-time.After(2 * time.Second):
		t.Fatal("server did not report the rejection encoding cause")
	}
	shutdownCh := make(chan struct{})
	go func() {
		for range clientConn.ErrorChan() {
		}
		close(shutdownCh)
	}()
	select {
	case <-shutdownCh:
	case <-time.After(2 * time.Second):
		t.Fatal("client error channel did not close after peer shutdown")
	}
}

func TestLocalTxSubmissionRejectReason_PreservesTypedReason(t *testing.T) {
	t.Parallel()

	typed := &gledger.EraMismatch{
		OtherEra: gledger.EraInfo{
			Index: gledger.EraIdShelley,
			Name:  "Shelley",
		},
		LedgerEra: gledger.EraInfo{
			Index: gledger.EraIdByron,
			Name:  "Byron",
		},
	}
	wrapped := fmt.Errorf("validate transaction: %w", typed)

	err := newLocalTxSubmissionRejectReason(gledger.EraIdShelley, wrapped)
	assert.Same(t, wrapped, err)

	var reason cborRejectReason
	require.ErrorAs(t, err, &reason)
	require.NotNil(t, reason)

	wireBytes, marshalErr := reason.MarshalCBOR()
	require.NoError(t, marshalErr)

	decoded, decodeErr := gledger.NewTxSubmitErrorFromCbor(wireBytes)
	require.NoError(t, decodeErr)

	var eraMismatch *gledger.EraMismatch
	require.ErrorAs(t, decoded, &eraMismatch)
	require.NotNil(t, eraMismatch)
	assert.Equal(t, typed.OtherEra, eraMismatch.OtherEra)
	assert.Equal(t, typed.LedgerEra, eraMismatch.LedgerEra)
}

// Exercise the protocol callback and real mempool decode rejection. Unsupported
// eras have no ledger ApplyTxError representation and must fail encoding rather
// than emit a fabricated Conway error.
func TestLocalTxSubmissionServerSubmitTx_RejectsUnrepresentableEra(
	t *testing.T,
) {
	t.Parallel()

	for _, era := range []uint16{255, 256, 257, 65535} {
		t.Run(fmt.Sprint(era), func(t *testing.T) {
			o, connID := newTxSubmissionTestOuroboros(t)
			err := o.localtxsubmissionServerSubmitTx(
				olocaltxsubmission.CallbackContext{ConnectionId: connID},
				olocaltxsubmission.NewMsgSubmitTx(
					era,
					[]byte{0x80},
				).Transaction,
			)
			require.ErrorContains(t, err, "decode transaction")
			var reason cborRejectReason
			require.ErrorAs(t, err, &reason)
			_, err = reason.MarshalCBOR()
			require.ErrorContains(t, err, "not representable")
		})
	}
}

func localTxSubmissionTestCtx() olocaltxsubmission.CallbackContext {
	return olocaltxsubmission.CallbackContext{
		ConnectionId: connection.NewConnectionId(
			&net.TCPAddr{},
			&net.TCPAddr{},
		),
	}
}

func localTxSubmissionTestMsg(raw []byte) olocaltxsubmission.MsgSubmitTxTransaction {
	return olocaltxsubmission.MsgSubmitTxTransaction{
		EraId: uint16(gledger.EraIdConway),
		Raw:   cbor.Tag{Number: 24, Content: raw},
	}
}

type recordingChainMempool struct {
	added chan sdkchain.Tx
}

func (m *recordingChainMempool) AddTx(_ context.Context, tx sdkchain.Tx) error {
	m.added <- tx
	return nil
}

func (*recordingChainMempool) RemoveTx(string) {}

func TestLocalTxSubmissionUsesChainMempoolRole(t *testing.T) {
	t.Parallel()

	role := &recordingChainMempool{added: make(chan sdkchain.Tx, 1)}
	o := newOuroboros(OuroborosConfig{ChainMempool: role})
	raw := []byte{0x80}

	require.NoError(t, o.localtxsubmissionServerSubmitTx(
		localTxSubmissionTestCtx(),
		localTxSubmissionTestMsg(raw),
	))
	tx := testutil.RequireReceive(t, role.added, time.Second, "transaction admission")
	assert.Equal(t, uint(gledger.EraIdConway), tx.View().Type)
	encoded, err := tx.Bytes()
	require.NoError(t, err)
	assert.Equal(t, raw, encoded)
}

// TestLocalTxSubmissionServerSubmitTx_AcceptsValidTransaction proves a valid
// transaction is accepted and lands in the mempool.
func TestLocalTxSubmissionServerSubmitTx_AcceptsValidTransaction(t *testing.T) {
	t.Parallel()

	o, _ := newTxSubmissionTestOuroboros(t)
	fixture := txsubmissionTestFixtures(t)[0]

	require.NoError(t, o.localtxsubmissionServerSubmitTx(
		localTxSubmissionTestCtx(),
		localTxSubmissionTestMsg(fixture.body),
	))

	txs := o.mempool.Transactions()
	require.Len(t, txs, 1)
	assert.Equal(t, fixture.hash, txs[0].Hash)
}

// TestLocalTxSubmissionServerSubmitTx_RequiresMempool covers the
// unavailable-dependency case: it is a node fault, so it must not be encoded
// as a ledger rejection of the transaction.
func TestLocalTxSubmissionServerSubmitTx_RequiresMempool(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{})

	require.NotPanics(t, func() {
		err := o.localtxsubmissionServerSubmitTx(
			localTxSubmissionTestCtx(),
			localTxSubmissionTestMsg([]byte{0x80}),
		)
		require.ErrorIs(t, err, errLocalTxSubmissionMempoolUnavailable)
		var reason cborRejectReason
		require.NotErrorAs(t, err, &reason)
	})
}

// TestLocalTxSubmissionProtocol_AcceptThenReject drives the real handler over
// a connection: a valid transaction is accepted, a malformed one is rejected
// with an error the client can read, and the connection stays usable.
func TestLocalTxSubmissionProtocol_AcceptThenReject(t *testing.T) {
	t.Parallel()

	o, _ := newTxSubmissionTestOuroboros(t)
	conn := newNtCTestClientConn(
		t,
		gouroboros.WithLocalTxSubmissionConfig(
			olocaltxsubmission.NewConfig(
				o.localtxsubmissionServerConnOpts()...,
			),
		),
	)
	client := conn.LocalTxSubmission().Client
	require.NotNil(t, client)
	fixtures := txsubmissionTestFixtures(t)

	require.NoError(t, client.SubmitTx(
		gledger.EraIdConway, fixtures[0].body,
	))
	require.Len(t, o.mempool.Transactions(), 1)

	err := client.SubmitTx(gledger.EraIdConway, []byte{0xff, 0x00, 0x01})
	require.Error(t, err)
	var rejected olocaltxsubmission.TransactionRejectedError
	require.ErrorAs(t, err, &rejected)
	require.Len(t, o.mempool.Transactions(), 1)

	require.NoError(t, client.SubmitTx(
		gledger.EraIdConway, fixtures[1].body,
	))
	require.Len(t, o.mempool.Transactions(), 2)
}

// blockingLocalTxMempool stands in for a mempool whose admission is parked
// behind the mutation gate. It records the context each call received and
// returns only when released, as the real gate cannot be left early.
type blockingLocalTxMempool struct {
	mempool.Service
	entered chan context.Context
	release chan struct{}
	// holdThroughCancel keeps the call parked after its context ends, like a
	// call waiting on the gate.
	holdThroughCancel bool
}

func newBlockingLocalTxMempool() *blockingLocalTxMempool {
	return &blockingLocalTxMempool{
		entered: make(chan context.Context, 64),
		release: make(chan struct{}),
	}
}

func (m *blockingLocalTxMempool) AddTransaction(
	ctx context.Context,
	_ uint,
	_ []byte,
) error {
	m.entered <- ctx
	if m.holdThroughCancel {
		<-m.release
		return nil
	}
	select {
	case <-m.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func localTxSubmissionTestConnId(port int) connection.ConnectionId {
	return connection.NewConnectionId(
		&net.TCPAddr{},
		&net.TCPAddr{Port: port},
	)
}

// The validation context must end when the connection is torn down.
func TestLocalTxSubmissionServerSubmitTx_CancelsOnConnectionClose(
	t *testing.T,
) {
	t.Parallel()

	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	conn := newNtCTestClientConn(t)
	require.True(t, cm.AddConnection(conn, false, conn.Id().RemoteAddr.String()))
	o := newOuroboros(OuroborosConfig{ConnManager: cm})
	pool := newBlockingLocalTxMempool()
	setTestMempool(t, o, pool)
	t.Cleanup(func() { close(pool.release) })
	// Supply no bearer context so this test exercises the manager's
	// teardown notification independently of the unregistered-bearer path.
	cb := olocaltxsubmission.CallbackContext{ConnectionId: conn.Id()}
	result := make(chan error, 1)
	go func() {
		result <- o.localtxsubmissionServerSubmitTx(
			cb, localTxSubmissionTestMsg([]byte{0x80}),
		)
	}()
	valCtx := testutil.RequireReceive(
		t, pool.entered, 5*time.Second, "validation start",
	)
	require.NoError(t, valCtx.Err())

	require.NoError(t, conn.Close(t.Context()))

	select {
	case <-valCtx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("validation context not cancelled by connection close")
	}
	err := testutil.RequireReceive(
		t, result, 5*time.Second, "callback return",
	)
	require.EqualError(t, err, "local transaction submission unavailable")
	var reason cborRejectReason
	require.NotErrorAs(t, err, &reason,
		"a cancelled validation is not a ledger rejection")
}

// The listener starts an NtC connection's protocols before registering it with
// the connection manager, so a submission can arrive while the manager knows
// nothing of the connection. Closing the bearer must still cancel validation.
func TestLocalTxSubmissionProtocol_UnregisteredConnCloseCancels(
	t *testing.T,
) {
	t.Parallel()

	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{},
	)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		require.NoError(t, cm.Stop(ctx))
	})
	o := newOuroboros(OuroborosConfig{ConnManager: cm})
	pool := newBlockingLocalTxMempool()
	setTestMempool(t, o, pool)
	t.Cleanup(func() { close(pool.release) })
	conn := newNtCTestClientConn(
		t,
		gouroboros.WithLocalTxSubmissionConfig(
			olocaltxsubmission.NewConfig(
				o.localtxsubmissionServerConnOpts()...,
			),
		),
	)
	client := conn.LocalTxSubmission().Client
	require.NotNil(t, client)
	go func() {
		_ = client.SubmitTx(gledger.EraIdConway, []byte{0x80})
	}()
	valCtx := testutil.RequireReceive(
		t, pool.entered, 5*time.Second, "validation start",
	)
	require.NoError(t, valCtx.Err())

	require.NoError(t, conn.Close(context.Background()))

	select {
	case <-valCtx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("validation context not cancelled when the bearer closed")
	}
}

// cardano-node's LocalTxSubmission has no "mempool full" rejection: it holds
// the submission until a block frees room, then validates it.
func TestLocalTxSubmissionServerSubmitTx_WaitsForMempoolRoom(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)[:2]
	capacity := max(
		txsubmissionRetainedSize(t, fixtures[0].body),
		txsubmissionRetainedSize(t, fixtures[1].body),
	)
	o, _ := newTxSubmissionTestOuroboros(t, func(cfg *mempool.MempoolConfig) {
		cfg.MempoolCapacity = capacity
	})
	require.NoError(t, o.localtxsubmissionServerSubmitTx(
		localTxSubmissionTestCtx(),
		localTxSubmissionTestMsg(fixtures[0].body),
	))

	result := make(chan error, 1)
	go func() {
		result <- o.localtxsubmissionServerSubmitTx(
			localTxSubmissionTestCtx(),
			localTxSubmissionTestMsg(fixtures[1].body),
		)
	}()
	require.Never(
		t,
		func() bool { return len(result) > 0 },
		100*time.Millisecond,
		5*time.Millisecond,
		"a full mempool holds the submission",
	)

	o.mempool.RemoveTransaction(fixtures[0].hash)
	require.NoError(t, testutil.RequireReceive(
		t, result, 10*time.Second, "submission admitted once room was freed",
	))
	txs := o.mempool.Transactions()
	require.Len(t, txs, 1)
	assert.Equal(t, fixtures[1].hash, txs[0].Hash)
}
