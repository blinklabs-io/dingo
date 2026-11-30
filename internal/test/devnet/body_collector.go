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
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// FetchedBody is evidence from a separate body-fetch client, not an inferred
// ledger application. Its full IDs can be joined to canonical header history.
// The gzip artifact contains length-prefixed CBOR; Offset addresses the CBOR
// bytes in that uncompressed stream, after its eight-byte big-endian length.
type FetchedBody struct {
	Node          string                       `json:"node"`
	FetchSession  uint64                       `json:"fetch_session"`
	HeaderSession uint64                       `json:"header_session"`
	Request       uint64                       `json:"request"`
	Header        ObservedHeader               `json:"header"`
	Transactions  []experiment.BodyTransaction `json:"transactions"`
	Artifact      string                       `json:"artifact"`
	Offset        uint64                       `json:"offset"`
	Bytes         uint64                       `json:"bytes"`
	SHA256        string                       `json:"sha256"`
	HeaderAt      time.Time                    `json:"header_at"`
	FetchStart    time.Time                    `json:"fetch_start"`
	FetchEnd      time.Time                    `json:"fetch_end"`
	FetchNS       int64                        `json:"fetch_ns"`
}

type bodySource struct {
	endpoint          NodeEndpoint
	queue             chan ChainObservation
	file              *os.File
	gzip              *gzip.Writer
	path              string
	generation        uint64
	ready             chan struct{}
	connectionContext context.Context
	cancelConnection  context.CancelFunc
}

// BodyCollector owns explicitly declared block-fetch clients. Its bounded
// queue never stalls ChainSync: overflow is an experiment failure, not a drop
// that can be silently omitted from outcome populations.
type BodyCollector struct {
	mu      sync.Mutex
	closed  bool
	sources map[string]*bodySource
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	done    chan struct{}
	errMu   sync.Mutex
	err     error
	journal *experiment.Journal
	magic   uint32
	observe func(FetchedBody) error
	fail    func(error)
}

// StartBodyCollector creates one separate fetch connection for each endpoint.
// capacity is an explicit experiment parameter, recorded with the client role.
func StartBodyCollector(
	ctx context.Context,
	endpoints []NodeEndpoint,
	magic uint32,
	directory string,
	capacity int,
	j *experiment.Journal,
	observe func(FetchedBody) error,
	fail func(error),
) (*BodyCollector, error) {
	if capacity <= 0 {
		return nil, errors.New(
			"body collector requires an explicit positive queue capacity",
		)
	}
	seen := make(map[string]bool)
	if len(endpoints) == 0 {
		return nil, errors.New(
			"body collection requires declared source endpoints",
		)
	}
	for _, ep := range endpoints {
		if ep.Name == "" || strings.ContainsAny(ep.Name, "/\\\x00") ||
			seen[ep.Name] {
			return nil, errors.New("invalid or duplicate body source")
		}
		seen[ep.Name] = true
	}
	run, cancel := context.WithCancel(ctx)
	c := &BodyCollector{
		sources: make(map[string]*bodySource),
		ctx:     run,
		cancel:  cancel,
		done:    make(chan struct{}),
		journal: j,
		magic:   magic,
		observe: observe,
		fail:    fail,
	}
	for _, ep := range endpoints {
		path := filepath.Join(directory, ep.Name+".bodies.cbor.gz")
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			cancel()
			for _, s := range c.sources {
				_ = s.file.Close()
			}
			return nil, err
		}
		connectionContext, cancelConnection := context.WithCancel(run)
		ready := make(chan struct{})
		close(ready)
		c.sources[ep.Name] = &bodySource{
			endpoint:          ep,
			queue:             make(chan ChainObservation, capacity),
			file:              f,
			gzip:              gzip.NewWriter(f),
			path:              path,
			generation:        1,
			ready:             ready,
			connectionContext: connectionContext,
			cancelConnection:  cancelConnection,
		}
	}
	for _, s := range c.sources {
		c.wg.Go(func() { c.run(run, s) })
	}
	go func() { c.wg.Wait(); close(c.done) }()
	if err := j.Append("body-collector", 0, "collector.roles", time.Now(), map[string]any{"kind": "separate-body-fetch", "endpoints": endpoints, "eligible_nodes": false, "queue_capacity": capacity}); err != nil {
		c.recordError(err)
	}
	return c, nil
}

// Enqueue retains callback identities without fetching inside ChainSync.
func (c *BodyCollector) Enqueue(e ChainObservation) error {
	if e.Kind != "roll_forward" {
		return nil
	}
	if e.Header == nil || len(e.Header.Hash) != 32 ||
		len(e.Header.PrevHash) != 32 {
		return errors.New("body collection requires full header ancestry")
	}
	header := *e.Header
	header.Hash = slices.Clone(header.Hash)
	header.PrevHash = slices.Clone(header.PrevHash)
	header.LeiosAnnouncementHash = slices.Clone(header.LeiosAnnouncementHash)
	e.Header = &header
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("body collector already finalized")
	}
	s := c.sources[e.Node]
	if s == nil {
		return errors.New("undeclared body-fetch source")
	}
	select {
	case s.queue <- e:
		return nil
	default:
		err := errors.New(
			"body-fetch collector overflow invalidates outcome coverage",
		)
		c.recordError(err)
		return err
	}
}

func (c *BodyCollector) recordError(err error) {
	if err == nil {
		return
	}
	c.errMu.Lock()
	first := c.err == nil
	c.err = errors.Join(c.err, err)
	c.errMu.Unlock()
	if first && c.fail != nil {
		c.fail(err)
	}
	c.cancel()
}

// BeginDisruption closes a declared source connection before a managed restart.
// Only failures crossing this explicit boundary are eligible for a new attempt.
func (c *BodyCollector) BeginDisruption(node string) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sources[node]
	if c.closed || s == nil {
		return 0, errors.New(
			"cannot disrupt an unknown or finalized body source",
		)
	}
	select {
	case <-s.ready:
	default:
		return 0, errors.New("body source already has an active disruption")
	}
	s.cancelConnection()
	s.generation++
	s.ready = make(chan struct{})
	s.connectionContext, s.cancelConnection = context.WithCancel(c.ctx)
	return s.generation, nil
}

// EndDisruption releases queued work after the same managed node is ready.
func (c *BodyCollector) EndDisruption(node string, generation uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sources[node]
	if c.closed || s == nil || s.generation != generation {
		return errors.New("body source disruption identity changed")
	}
	select {
	case <-s.ready:
		return errors.New("body source disruption already ended")
	default:
		close(s.ready)
	}
	return nil
}

func (c *BodyCollector) sourceConnection(
	s *bodySource,
) (uint64, <-chan struct{}, context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return s.generation, s.ready, s.connectionContext
}

func (c *BodyCollector) run(ctx context.Context, s *bodySource) {
	var resultErr error
	var count, offset, attempt, connectionGeneration uint64
	defer func() {
		resultErr = errors.Join(
			resultErr,
			s.gzip.Close(),
			s.file.Sync(),
			s.file.Close(),
		)
		digest, err := experiment.FileSHA256(s.path)
		resultErr = errors.Join(resultErr, err)
		text := ""
		if resultErr != nil {
			text = resultErr.Error()
		}
		resultErr = errors.Join(
			resultErr,
			c.journal.Append(
				s.endpoint.Name+".blockfetch",
				1,
				"body.final",
				time.Now(),
				map[string]any{
					"records":            count,
					"uncompressed_bytes": offset,
					"artifact":           filepath.Base(s.path),
					"sha256":             digest,
					"complete":           resultErr == nil,
					"error":              text,
				},
			),
		)
		c.recordError(resultErr)
	}()
	var conn *ouroboros.Connection
	defer func() {
		if conn != nil {
			resultErr = errors.Join(
				resultErr,
				conn.Close(context.WithoutCancel(ctx)),
			)
		}
	}()
	for {
		var e ChainObservation
		select {
		case <-ctx.Done():
			resultErr = context.Cause(ctx)
			return
		case next, ok := <-s.queue:
			if !ok {
				return
			}
			e = next
		}
	fetchAgain:
		generation, ready, connectionContext := c.sourceConnection(s)
		select {
		case <-ctx.Done():
			resultErr = context.Cause(ctx)
			return
		case <-ready:
		}
		if conn != nil && connectionGeneration != generation {
			_ = conn.Close(context.WithoutCancel(ctx))
			conn = nil
		}
		if conn == nil {
			var err error
			//nolint:contextcheck // This is the per-source child of the collection context, cancelled at a declared disruption.
			conn, err = dialBodyCollector(
				connectionContext,
				s.endpoint.Address,
				c.magic,
			)
			if err != nil {
				current, _, _ := c.sourceConnection(s)
				writeErr := c.journal.Append(
					s.endpoint.Name+".blockfetch",
					generation,
					"body.connection.failed",
					time.Now(),
					map[string]any{
						"header":              e.Header,
						"error":               err.Error(),
						"declared_disruption": current != generation,
					},
				)
				if writeErr != nil {
					resultErr = writeErr
					return
				}
				if current != generation && ctx.Err() == nil {
					goto fetchAgain
				}
				resultErr = err
				return
			}
			connectionGeneration = generation
		}
		attempt++
		start := time.Now()
		block, err := conn.BlockFetch().Client.GetBlock(
			pcommon.NewPoint(e.Header.Slot, e.Header.Hash),
		)
		end := time.Now()
		if err != nil {
			current, _, _ := c.sourceConnection(s)
			if writeErr := c.journal.Append(s.endpoint.Name+".blockfetch", generation, "body.attempt.failed", end, map[string]any{"attempt": attempt, "header": e.Header, "error": err.Error(), "declared_disruption": current != generation, "duration_ns": end.Sub(start).Nanoseconds()}); writeErr != nil {
				resultErr = writeErr
				return
			}
			if current != generation && ctx.Err() == nil {
				_ = conn.Close(context.WithoutCancel(ctx))
				conn = nil
				// The interrupted header stays ahead of all queued work.
				goto fetchAgain
			}
			resultErr = fmt.Errorf("fetch observed full block: %w", err)
			return
		}
		if block.Hash().String() != hex.EncodeToString(e.Header.Hash) ||
			block.PrevHash().
				String() !=
				hex.EncodeToString(
					e.Header.PrevHash,
				) ||
			block.SlotNumber() != e.Header.Slot ||
			block.BlockNumber() != e.Header.BlockNumber {
			resultErr = errors.New(
				"fetched body does not match the observed full header",
			)
			return
		}
		raw := block.Cbor()
		digest := sha256.Sum256(raw)
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(raw)))
		if _, err = s.gzip.Write(size[:]); err == nil {
			_, err = s.gzip.Write(raw)
		}
		if err != nil {
			resultErr = err
			return
		}
		count++
		body := FetchedBody{
			Node:          e.Node,
			FetchSession:  connectionGeneration,
			HeaderSession: e.Session,
			Request:       attempt,
			Header:        *e.Header,
			Artifact:      filepath.Base(s.path),
			Offset:        offset + 8,
			Bytes:         uint64(len(raw)),
			SHA256:        hex.EncodeToString(digest[:]),
			HeaderAt:      e.At.UTC(),
			FetchStart:    start.UTC(),
			FetchEnd:      end.UTC(),
			FetchNS:       end.Sub(start).Nanoseconds(),
		}
		for _, tx := range block.Transactions() {
			body.Transactions = append(
				body.Transactions,
				experiment.BodyTransaction{
					Hash:          tx.Hash().String(),
					DeclaredValid: tx.IsValid(),
				},
			)
		}
		offset += 8 + uint64(len(raw))
		if err = c.journal.Append(e.Node+".blockfetch", connectionGeneration, "body.fetched", end, body); err != nil {
			resultErr = err
			return
		}
		if c.observe != nil {
			if err = c.observe(body); err != nil {
				resultErr = err
				return
			}
		}
	}
}

// Finish stops accepting headers and drains every queued fetch. Call it after
// stopping the header observers. The deadline cancels blocked protocol reads.
func (c *BodyCollector) Finish(ctx context.Context) error {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		for _, s := range c.sources {
			close(s.queue)
		}
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		c.recordError(ctx.Err())
		<-c.done
	case <-c.done:
	}
	c.cancel()
	c.errMu.Lock()
	defer c.errMu.Unlock()
	return c.err
}

func dialBodyCollector(
	ctx context.Context,
	address string,
	magic uint32,
) (*ouroboros.Connection, error) {
	raw, err := (&net.Dialer{Timeout: observerDialTimeout}).DialContext(
		ctx,
		"tcp",
		address,
	)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	if err = raw.SetDeadline(time.Now().Add(observerDialTimeout)); err != nil {
		stop()
		_ = raw.Close()
		return nil, err
	}
	bf, err := blockfetch.NewConfig()
	if err != nil {
		stop()
		_ = raw.Close()
		return nil, err
	}
	conn, err := ouroboros.NewConnection(
		ouroboros.WithConnection(raw),
		ouroboros.WithNetworkMagic(magic),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithKeepAlive(true),
		ouroboros.WithBlockFetchConfig(bf),
	)
	if err == nil {
		err = raw.SetDeadline(time.Time{})
	}
	if err != nil {
		stop()
		_ = raw.Close()
		if conn != nil {
			_ = conn.Close(context.WithoutCancel(ctx))
		}
		return nil, err
	}
	// The collection context owns cancellation throughout the connection's
	// lifetime, including a blocked request during finalization.
	return conn, nil
}
