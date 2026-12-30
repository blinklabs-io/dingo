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
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// rejectKinds are the columns of pump.csv that count rejections by cause.
var rejectKinds = []string{"inputs", "fee", "witness", "full", "other"}

func classify(err error) string {
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "fee"):
		return "fee"
	// Dingo reports a transaction whose inputs are all spent, which is what
	// an output lost to a rollback produces, as a Dijkstra failure of type 3
	// that the client cannot decode further.
	case strings.Contains(msg, "input") || strings.Contains(msg, "failuretype 3"):
		return "inputs"
	case strings.Contains(msg, "witness") || strings.Contains(msg, "signature"):
		return "witness"
	case strings.Contains(msg, "full") || strings.Contains(msg, "capacity"):
		return "full"
	}
	return "other"
}

// outputTooSmall reports a refusal of an output under the ledger's minimum,
// which is what spending an output too small to pay its own fee produces.
// Dingo words it "output too small"; the reference ledger names it
// OutputTooSmallUTxO.
func outputTooSmall(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "output too small") ||
		strings.Contains(msg, "outputtoosmall")
}

type stats struct {
	submitted, accepted, rejected, connErrors atomic.Uint64
	byKind                                    [5]atomic.Uint64
}

type pump struct {
	cfg   pumpConfig
	net   *network
	conns []*nodeConn
	names []string

	mu    sync.Mutex
	lanes [][]utxo
	// dust holds outputs too small to spend alone, each folded into the
	// next lane spend; guarded by mu.
	dust []utxo
	// pparams, when read, lets a worker hold back a spend whose change
	// would fall under the minimum UTxO before submitting it.
	pparams lcommon.ProtocolParameters
	stats   stats

	resync atomic.Bool
	// readLedger lists the pump's outputs in the ledger for a resync. Each
	// call runs on a connection of its own, and resyncTimeout bounds it: a
	// node-to-client query has no deadline, and one that never answered
	// left every lane empty for the rest of a run.
	readLedger    func(context.Context) ([]utxo, error)
	resyncEvery   time.Duration
	resyncTimeout time.Duration
	// chained is true when the lanes were spread over every node because
	// each node's ledger held the split. When it is false the split is still
	// unconfirmed, so every lane lives on the first node, and a rebuild from
	// the ledger keeps them there.
	chained bool

	logMu   sync.Mutex
	txs     *bufio.Writer
	samples map[string]bool
}

func run(ctx context.Context, cfg pumpConfig) error {
	n, err := loadNetwork(cfg.dir)
	if err != nil {
		return err
	}
	p := &pump{cfg: cfg, net: n, samples: map[string]bool{}}
	for spec := range strings.SplitSeq(cfg.nodes, ",") {
		name, conn := nodeEndpoint(cfg.dir, spec, n.magic)
		p.names = append(p.names, name)
		p.conns = append(p.conns, conn)
	}
	p.lanes = make([][]utxo, len(p.conns))
	p.readLedger = ledgerReader(p.conns[0], n.addr)
	p.resyncEvery = 5 * time.Second
	p.resyncTimeout = 30 * time.Second
	defer func() {
		for _, c := range p.conns {
			c.close(ctx)
		}
	}()

	txs, err := os.Create(filepath.Join(cfg.dir, "pump-txs.csv"))
	if err != nil {
		return err
	}
	defer txs.Close()
	p.txs = bufio.NewWriter(txs)
	fmt.Fprintln(p.txs, "unix_ms,node,tx_id,size_bytes,witness_bytes,fee,result")
	defer p.txs.Flush()

	mode := "classical"
	if n.pq {
		mode = "post-quantum"
	}
	fmt.Printf("pump: %s network, %.2f tx/s, %d lanes, %d workers per node, %d payload bytes, nodes %s\n",
		mode, cfg.rate, cfg.lanes, cfg.workers, cfg.payload, cfg.nodes)

	if err := p.waitForChain(ctx); err != nil {
		return err
	}
	if pp, err := p.conns[0].protocolParams(ctx); err == nil {
		p.pparams = pp
	} else {
		fmt.Printf("pump: no protocol parameters (%v); outputs under the minimum go to the ledger\n", err)
	}
	if err := p.start(ctx); err != nil {
		return err
	}

	csv, err := os.Create(filepath.Join(cfg.dir, "pump.csv"))
	if err != nil {
		return err
	}
	defer csv.Close()
	fmt.Fprintf(csv, "unix_time,submitted,accepted,rejected,conn_errors,rej_%s\n",
		strings.Join(rejectKinds, ",rej_"))

	if cfg.duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.duration)
		defer cancel()
	}
	var wg sync.WaitGroup
	for i := range p.conns {
		for w := range cfg.workers {
			// A submission waits for the node's verdict, so each worker
			// beyond the first needs a connection of its own to overlap them.
			conn := p.conns[i]
			if w > 0 {
				conn = conn.clone()
				defer conn.close(ctx)
			}
			wg.Go(func() { p.worker(ctx, i, conn) })
		}
	}
	wg.Go(func() { p.resyncLoop(ctx) })
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-tick.C:
			p.row(csv)
			p.txs.Flush()
		}
	}
	wg.Wait()
	p.row(csv)
	fmt.Printf("pump: submitted %d, accepted %d, rejected %d, connection errors %d\n",
		p.stats.submitted.Load(), p.stats.accepted.Load(),
		p.stats.rejected.Load(), p.stats.connErrors.Load())
	return nil
}

func (p *pump) row(w *os.File) {
	fmt.Fprintf(w, "%d,%d,%d,%d,%d", time.Now().Unix(),
		p.stats.submitted.Load(), p.stats.accepted.Load(),
		p.stats.rejected.Load(), p.stats.connErrors.Load())
	for i := range rejectKinds {
		fmt.Fprintf(w, ",%d", p.stats.byKind[i].Load())
	}
	fmt.Fprintln(w)
}

// waitForChain blocks until the first node reports a block, which means the
// nodes are past genesis and accepting transactions.
func (p *pump) waitForChain(ctx context.Context) error {
	deadline := time.Now().Add(p.cfg.wait)
	for {
		if no, err := p.conns[0].blockNo(ctx); err == nil && no >= 1 {
			fmt.Printf("pump: chain at block %d\n", no)
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("no block before the wait elapsed")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// start gives the lanes their first outputs: the split of the faucet's
// genesis output, or on a network whose genesis does not fund the faucet,
// what the ledger holds at its address.
func (p *pump) start(ctx context.Context) error {
	if !p.net.fromLedger {
		return p.split(ctx, p.net.funds)
	}
	readCtx, cancel := context.WithTimeout(ctx, p.resyncTimeout)
	us, err := p.readLedger(readCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("read the faucet's outputs: %w", err)
	}
	fund, keep, err := planLedgerStart(us, p.cfg.lanes)
	if err != nil {
		return err
	}
	if fund == nil {
		// Outputs in the ledger are on every node that follows it.
		p.chained = true
		p.lanes = distributeLanes(keep, len(p.lanes), true)
		fmt.Printf("pump: reusing %d outputs from the ledger\n", len(keep))
		return nil
	}
	fmt.Printf("pump: splitting a ledger output of %d lovelace\n", fund.value)
	if err := p.split(ctx, *fund); err != nil {
		return err
	}
	p.lanes[0] = append(p.lanes[0], keep...)
	return nil
}

// planLedgerStart picks how the pump starts from the outputs at its address.
// With at least one output per lane, as after a restart, it reuses them all;
// otherwise it splits the largest and keeps the rest as extra lane outputs.
func planLedgerStart(us []utxo, lanes int) (*utxo, []utxo, error) {
	if len(us) == 0 {
		return nil, nil, errors.New("the ledger holds no outputs at the faucet address")
	}
	if len(us) >= lanes {
		return nil, us, nil
	}
	largest := 0
	for i, u := range us {
		if u.value > us[largest].value {
			largest = i
		}
	}
	fund := us[largest]
	keep := append(append([]utxo{}, us[:largest]...), us[largest+1:]...)
	return &fund, keep, nil
}

// split turns one funding output into one output per lane. Lanes
// chain on these outputs, and a node can only chain on an output its mempool
// or ledger holds, so the pump waits for the split to reach every node's
// ledger and gives up after splitWait. Then every lane stays on the first
// node, whose mempool holds the split.
func (p *pump) split(ctx context.Context, fund utxo) error {
	var lastErr error
	for range 20 {
		tx, err := buildSpend(
			p.net.signer, p.net.fee, fund, p.net.addrRaw, p.cfg.lanes, 0,
		)
		if err != nil {
			return err
		}
		if _, err := p.conns[0].submit(ctx, tx.cbor); err != nil {
			lastErr = err
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(2 * time.Second):
			}
			continue
		}
		fmt.Printf("pump: split submitted as %x\n", tx.id)
		p.chained = p.waitForSplit(ctx, tx.id)
		for i, u := range tx.outputs {
			node := 0
			if p.chained {
				node = i % len(p.lanes)
			}
			p.lanes[node] = append(p.lanes[node], u)
		}
		if !p.chained {
			fmt.Printf("pump: split not on every ledger after %s; every lane stays on %s\n",
				p.cfg.splitWait, p.names[0])
		}
		return nil
	}
	return fmt.Errorf("split rejected: %w", lastErr)
}

func (p *pump) waitForSplit(ctx context.Context, id [32]byte) bool {
	deadline := time.Now().Add(p.cfg.splitWait)
	for _, c := range p.conns {
		for {
			if found, err := c.hasOutput(ctx, p.net.addr, id); err == nil && found {
				break
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				return false
			}
			select {
			case <-ctx.Done():
				return false
			case <-time.After(time.Second):
			}
		}
	}
	return true
}

func (p *pump) worker(ctx context.Context, idx int, conn *nodeConn) {
	// Each worker carries an equal share of the rate, unless the lanes all
	// sit on the first node and only its workers run.
	workers := float64(len(p.conns) * p.cfg.workers)
	if !p.chained {
		if idx != 0 {
			return
		}
		workers = float64(p.cfg.workers)
	}
	interval := time.Duration(float64(time.Second) * workers / p.cfg.rate)
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		in, extra, ok := p.take(idx)
		if !ok {
			continue
		}

		tx, err := buildSpend(
			p.net.signer, p.net.fee, in, p.net.addrRaw, 1, p.cfg.payload,
			extra...,
		)
		if err != nil {
			p.sample("build", err)
			// Alone, an input that cannot pay its own fee is too small.
			p.giveBack(idx, in, extra, len(extra) == 0)
			continue
		}
		if len(extra) == 0 {
			if below, err := belowMinimum(tx, p.pparams); err == nil && below {
				// The ledger would refuse the change; spend this output
				// with the next lane output instead.
				p.giveBack(idx, in, nil, true)
				continue
			}
		}
		p.stats.submitted.Add(1)
		rejected, err := conn.submit(ctx, tx.cbor)
		result := "accepted"
		switch {
		case err == nil:
			p.stats.accepted.Add(1)
			p.mu.Lock()
			p.lanes[idx] = append(p.lanes[idx], tx.outputs[0])
			p.mu.Unlock()
		case rejected:
			kind := classify(err)
			result = "rejected_" + kind
			p.stats.rejected.Add(1)
			for i, k := range rejectKinds {
				if k == kind {
					p.stats.byKind[i].Add(1)
				}
			}
			p.sample(kind, err)
			if kind == "inputs" {
				p.resync.Store(true)
			} else {
				p.giveBack(idx, in, extra, outputTooSmall(err))
			}
		default:
			result = "connection_error"
			p.stats.connErrors.Add(1)
			p.sample("connection", err)
			p.giveBack(idx, in, extra, false)
		}
		p.logMu.Lock()
		fmt.Fprintf(p.txs, "%d,%s,%s,%d,%d,%d,%s\n", time.Now().UnixMilli(),
			p.names[idx], hex.EncodeToString(tx.id[:]), len(tx.cbor),
			tx.witnessBytes, tx.fee, result)
		p.logMu.Unlock()
	}
}

// resyncLoop rebuilds the lanes from the ledger after an input was refused,
// which means the pump's own view of the outputs drifted from the chain.
func (p *pump) resyncLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(p.resyncEvery):
		}
		if !p.resync.Swap(false) {
			continue
		}
		readCtx, cancel := context.WithTimeout(ctx, p.resyncTimeout)
		us, err := p.readLedger(readCtx)
		cancel()
		if err == nil && len(us) == 0 {
			err = errors.New("the ledger holds no outputs")
		}
		if err != nil {
			p.sample("resync", err)
			// The refused inputs are gone from the lanes, so try again
			// rather than wait for a refusal that can no longer come.
			p.resync.Store(true)
			continue
		}
		p.mu.Lock()
		p.lanes = distributeLanes(us, len(p.lanes), p.chained)
		// The outputs read include any too small to spend alone; each is
		// set aside again the first time it is refused.
		p.dust = nil
		p.mu.Unlock()
		fmt.Printf("pump: resynced %d outputs from the ledger\n", len(us))
	}
}

// ledgerReader reads the outputs at addr from conn's node on a fresh
// connection per call. The query itself takes no context, so when ctx ends
// first the connection is closed under it and the call returns ctx's error.
func ledgerReader(conn *nodeConn, addr lcommon.Address) func(context.Context) ([]utxo, error) {
	return func(ctx context.Context) ([]utxo, error) {
		c := conn.clone()
		if err := c.connect(ctx); err != nil {
			return nil, err
		}
		raw := c.conn
		type result struct {
			us  []utxo
			err error
		}
		done := make(chan result, 1)
		go func() {
			us, err := c.utxosAt(ctx, addr)
			done <- result{us, err}
		}()
		select {
		case r := <-done:
			_ = raw.Close(context.WithoutCancel(ctx))
			return r.us, r.err
		case <-ctx.Done():
			_ = raw.Close(context.WithoutCancel(ctx))
			return nil, ctx.Err()
		}
	}
}

// distributeLanes spreads outputs read from the ledger over nodes lanes.
// Without chaining only the first node's worker runs, so every output goes
// to its lane: an output on another lane would never be spent, and a lane
// whose input was refused would stay empty for the rest of the run.
func distributeLanes(us []utxo, nodes int, chained bool) [][]utxo {
	lanes := make([][]utxo, nodes)
	for i, u := range us {
		lane := 0
		if chained {
			lane = i % nodes
		}
		lanes[lane] = append(lanes[lane], u)
	}
	return lanes
}

// sample prints the first occurrence of each distinct message.
func (p *pump) sample(kind string, err error) {
	msg := err.Error()
	if len(msg) > 300 {
		msg = msg[:300]
	}
	p.logMu.Lock()
	defer p.logMu.Unlock()
	key := kind + msg
	if len(p.samples) < 40 && !p.samples[key] {
		p.samples[key] = true
		fmt.Printf("pump: %s: %s\n", kind, msg)
	}
}

// take removes the next output of lane idx, together with one output too
// small to spend alone, if there is one, for the same transaction to absorb.
func (p *pump) take(idx int) (utxo, []utxo, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.lanes[idx]) == 0 {
		return utxo{}, nil, false
	}
	in := p.lanes[idx][0]
	p.lanes[idx] = p.lanes[idx][1:]
	var extra []utxo
	if len(p.dust) > 0 {
		extra = []utxo{p.dust[0]}
		p.dust = p.dust[1:]
	}
	return in, extra, true
}

// giveBack returns the inputs of a refused transaction that did not lose
// them. A lone output refused as too small leaves its lane, where it would
// be refused again on every pass, and waits to be spent with another.
func (p *pump) giveBack(idx int, in utxo, extra []utxo, tooSmall bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if tooSmall && len(extra) == 0 {
		p.dust = append(p.dust, in)
		return
	}
	p.lanes[idx] = append(p.lanes[idx], in)
	p.dust = append(p.dust, extra...)
}
