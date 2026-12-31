//go:build linux

// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocaltxsubmission "github.com/blinklabs-io/gouroboros/protocol/localtxsubmission"
)

// nodeConn is a node-to-client connection to one node.
type nodeConn struct {
	network string
	address string
	magic   uint32
	conn    *ouroboros.Connection
}

// nodeEndpoint reads one -nodes entry: NAME dials the node's socket in the
// run directory, and NAME=HOST:PORT dials its node-to-client TCP port, so the
// pump can run on another machine than the nodes it loads.
func nodeEndpoint(dir, spec string, magic uint32) (string, *nodeConn) {
	if name, addr, ok := strings.Cut(spec, "="); ok {
		return name, &nodeConn{network: "tcp", address: addr, magic: magic}
	}
	return spec, &nodeConn{
		network: "unix",
		address: filepath.Join(dir, "sock", spec+".socket"),
		magic:   magic,
	}
}

// clone returns an unconnected connection to the same node.
func (n *nodeConn) clone() *nodeConn {
	return &nodeConn{network: n.network, address: n.address, magic: n.magic}
}

func (n *nodeConn) connect(ctx context.Context) error {
	n.close(ctx)
	conn, err := ouroboros.New(
		ouroboros.WithNetworkMagic(n.magic),
		ouroboros.WithNodeToNode(false),
		ouroboros.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	if err != nil {
		return err
	}
	if err := conn.DialTimeout(n.network, n.address, 5*time.Second); err != nil {
		_ = conn.Close(context.WithoutCancel(ctx))
		return err
	}
	n.conn = conn
	return nil
}

func (n *nodeConn) close(ctx context.Context) {
	if n.conn != nil {
		_ = n.conn.Close(context.WithoutCancel(ctx))
		n.conn = nil
	}
}

// submit sends a Dijkstra transaction. A rejection comes back as the node's
// reason; any other error is a broken connection, so the connection is
// dropped and reopened on the next call.
func (n *nodeConn) submit(ctx context.Context, txCbor []byte) (rejected bool, err error) {
	if n.conn == nil {
		if err := n.connect(ctx); err != nil {
			return false, err
		}
	}
	proto := n.conn.LocalTxSubmission()
	if proto == nil || proto.Client == nil {
		n.close(ctx)
		return false, errors.New("local tx submission is unavailable")
	}
	err = proto.Client.SubmitTx(uint16(ledger.EraIdDijkstra), txCbor)
	if err == nil {
		return false, nil
	}
	if _, ok := errors.AsType[olocaltxsubmission.TransactionRejectedError](err); ok {
		return true, err
	}
	n.close(ctx)
	return false, err
}

func (n *nodeConn) blockNo(ctx context.Context) (int64, error) {
	if n.conn == nil {
		if err := n.connect(ctx); err != nil {
			return 0, err
		}
	}
	no, err := n.conn.LocalStateQuery().Client.GetChainBlockNo()
	if err != nil {
		n.close(ctx)
	}
	return no, err
}

// utxosAt lists the outputs the node's ledger holds for addr.
func (n *nodeConn) utxosAt(ctx context.Context, addr lcommon.Address) ([]utxo, error) {
	if n.conn == nil {
		if err := n.connect(ctx); err != nil {
			return nil, err
		}
	}
	res, err := n.conn.LocalStateQuery().Client.GetUTxOByAddress(
		[]lcommon.Address{addr},
	)
	if err != nil {
		n.close(ctx)
		return nil, err
	}
	var out []utxo
	for id, o := range res.Results {
		amount := o.Amount()
		if amount == nil || !amount.IsUint64() {
			return nil, fmt.Errorf("unexpected amount in %x#%d", id.Hash, id.Idx)
		}
		u := utxo{index: uint32(id.Idx), value: amount.Uint64()} //nolint:gosec // outputs are far below 2^32
		copy(u.txID[:], id.Hash.Bytes())
		out = append(out, u)
	}
	return out, nil
}

// hasOutput reports whether the node's ledger holds an output of txID at addr.
func (n *nodeConn) hasOutput(
	ctx context.Context, addr lcommon.Address, txID [32]byte,
) (bool, error) {
	us, err := n.utxosAt(ctx, addr)
	if err != nil {
		return false, err
	}
	for _, u := range us {
		if u.txID == txID {
			return true, nil
		}
	}
	return false, nil
}

// tip reads the node's tip as "slot.blockhash".
func (n *nodeConn) tip(ctx context.Context) (string, error) {
	if n.conn == nil {
		if err := n.connect(ctx); err != nil {
			return "", err
		}
	}
	point, err := n.conn.LocalStateQuery().Client.GetChainPoint()
	if err != nil {
		n.close(ctx)
		return "", err
	}
	return fmt.Sprintf("%d.%x", point.Slot, point.Hash), nil
}

// protocolParams reads the node's current protocol parameters.
func (n *nodeConn) protocolParams(ctx context.Context) (lcommon.ProtocolParameters, error) {
	if n.conn == nil {
		if err := n.connect(ctx); err != nil {
			return nil, err
		}
	}
	pp, err := n.conn.LocalStateQuery().Client.GetCurrentProtocolParams()
	if err != nil {
		n.close(ctx)
	}
	return pp, err
}
