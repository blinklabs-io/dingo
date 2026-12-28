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

package devnetfaucet

import (
	"context"
	"errors"
	"fmt"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	olsq "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/blinklabs-io/gouroboros/protocol/localtxsubmission"
)

const dialTimeout = 5 * time.Second

// NodeBackend talks to a Dingo node over its node-to-client Unix socket (a named pipe on Windows). The
// node accepts a transaction only into its mempool and produces blocks on its
// own schedule, so the ledger-state queries are what show a payment applied.
type NodeBackend struct {
	socketPath string
}

// NewNodeBackend returns a Backend for the node listening on socketPath.
func NewNodeBackend(socketPath string) *NodeBackend {
	return &NodeBackend{socketPath: socketPath}
}

// connect opens a node-to-client connection bound to ctx, and returns a
// function that closes it. The node-to-client protocols set no timeouts, so
// closing the connection when ctx ends is what bounds a wedged node.
func (b *NodeBackend) connect(
	ctx context.Context,
) (*ouroboros.Connection, func(), error) {
	raw, err := dialNode(b.socketPath, dialTimeout)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrNotReady, err)
	}
	// ouroboros.New runs the handshake, which only closing the raw
	// connection interrupts.
	stopDial := context.AfterFunc(ctx, func() { _ = raw.Close() })
	conn, err := ouroboros.New(
		ouroboros.WithConnection(raw),
		ouroboros.WithNetworkMagic(NetworkMagic),
		ouroboros.WithNodeToNode(false),
	)
	if !stopDial() && err == nil {
		err = ctx.Err()
		_ = conn.Close(context.WithoutCancel(ctx))
	}
	if err != nil {
		_ = raw.Close()
		return nil, nil, fmt.Errorf("%w: %w", ErrNotReady, err)
	}
	closeConn := func() { _ = conn.Close(context.WithoutCancel(ctx)) }
	stop := context.AfterFunc(ctx, closeConn)
	return conn, func() {
		stop()
		closeConn()
	}, nil
}

func query[T any](
	ctx context.Context,
	b *NodeBackend,
	fn func(*olsq.Client) (T, error),
) (T, error) {
	var zero T
	conn, closeConn, err := b.connect(ctx)
	if err != nil {
		return zero, err
	}
	defer closeConn()
	protocol := conn.LocalStateQuery()
	if protocol == nil || protocol.Client == nil {
		return zero, errors.New("node does not offer local state query")
	}
	if err := protocol.Client.AcquireVolatileTip(); err != nil {
		return zero, fmt.Errorf(
			"%w: acquiring ledger tip: %w",
			ErrNotReady,
			err,
		)
	}
	defer protocol.Client.Release() //nolint:errcheck // the query result is authoritative
	return fn(protocol.Client)
}

// ProtocolParameters implements Backend.
func (b *NodeBackend) ProtocolParameters(
	ctx context.Context,
) (*conway.ConwayProtocolParameters, error) {
	return query(
		ctx,
		b,
		func(c *olsq.Client) (*conway.ConwayProtocolParameters, error) {
			params, err := c.GetCurrentProtocolParams()
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrNotReady, err)
			}
			conwayParams, ok := params.(*conway.ConwayProtocolParameters)
			if !ok {
				return nil, fmt.Errorf(
					"unsupported ledger era (parameters %T)",
					params,
				)
			}
			return conwayParams, nil
		},
	)
}

// UTxOs implements Backend.
func (b *NodeBackend) UTxOs(
	ctx context.Context,
	addr common.Address,
) ([]UTxO, error) {
	return query(ctx, b, func(c *olsq.Client) ([]UTxO, error) {
		result, err := c.GetUTxOByAddress([]common.Address{addr})
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrNotReady, err)
		}
		utxos := make([]UTxO, 0, len(result.Results))
		for id, out := range result.Results {
			if assets := out.Assets(); assets != nil || out.Datum() != nil {
				continue
			}
			if !out.Amount().IsUint64() {
				continue
			}
			utxos = append(utxos, UTxO{
				TxHash:   id.Hash,
				Index:    uint32(id.Idx), //nolint:gosec // indexes are small
				Lovelace: out.Amount().Uint64(),
			})
		}
		return utxos, nil
	})
}

// Submit implements Backend.
func (b *NodeBackend) Submit(ctx context.Context, tx []byte) error {
	conn, closeConn, err := b.connect(ctx)
	if err != nil {
		return err
	}
	defer closeConn()
	protocol := conn.LocalTxSubmission()
	if protocol == nil || protocol.Client == nil {
		return errors.New("node does not offer local tx submission")
	}
	err = protocol.Client.SubmitTx(ledger.EraIdConway, tx)
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[localtxsubmission.TransactionRejectedError](
		err,
	); ok {
		return err
	}
	return fmt.Errorf("%w: %w", ErrSubmitOutcomeUnknown, err)
}

// OutputExists implements Backend.
func (b *NodeBackend) OutputExists(
	ctx context.Context,
	txHash [32]byte,
	index uint32,
) (bool, error) {
	return query(ctx, b, func(c *olsq.Client) (bool, error) {
		result, err := c.GetUTxOByTxIn([]common.TransactionInput{
			shelley.ShelleyTransactionInput{TxId: txHash, OutputIndex: index},
		})
		if err != nil {
			return false, fmt.Errorf("%w: %w", ErrNotReady, err)
		}
		return len(result.Results) > 0, nil
	})
}
