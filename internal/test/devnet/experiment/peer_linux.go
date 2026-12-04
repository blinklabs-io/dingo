//go:build linux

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

package experiment

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"time"
)

// PeerRecord is the external executable's versioned control/evidence envelope.
// Raw peer observations remain byte-exact artifacts; this controller imports no
// mock evaluator or corpus implementation into the node's module graph.
type PeerRecord struct {
	Version        int       `json:"version"`
	Run            string    `json:"run"`
	Experiment     string    `json:"experiment"`
	Kind           string    `json:"kind"`
	At             time.Time `json:"at"`
	Role           string    `json:"role"`
	Endpoint       string    `json:"endpoint"`
	ManifestSHA256 string    `json:"manifest_sha256"`
	Sequence       uint64    `json:"sequence"`
	Count          uint64    `json:"count"`
	Session        uint64    `json:"session"`
	Complete       *bool     `json:"recording_complete"`
	Error          string    `json:"error"`
	Stats          *struct {
		Produced  *uint64 `json:"produced"`
		Delivered *uint64 `json:"delivered"`
		Dropped   *uint64 `json:"dropped"`
		Discarded *uint64 `json:"discarded"`
		Finalized bool    `json:"finalized"`
	} `json:"stats"`
	TransactionRefs []struct {
		Era  uint16 `json:"era"`
		Hash string `json:"hash"`
	} `json:"transaction_refs"`
}

// PeerRole declares traffic explicitly. A header follower and a body fetcher
// are separate clients and neither enlarges the eligible node denominator.
type PeerRole struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Target   string `json:"target"`
	Endpoint string `json:"endpoint"`
}

// PeerPlan binds a separately built mock executable to a checksummed manifest.
type PeerPlan struct {
	Process        ProcessSpec `json:"process"`
	Manifest       string      `json:"manifest"`
	ManifestSHA256 string      `json:"manifest_sha256"`
	Run            string      `json:"run"`
	Experiment     string      `json:"experiment"`
	Roles          []PeerRole  `json:"roles"`
	DurationNS     int64       `json:"duration_ns"`
}

// ExternalPeer owns the control pipe until the child finishes its full window
// and drain. EOF or an early stop cannot certify a successful experiment.
type ExternalPeer struct {
	Process   *Process
	plan      PeerPlan
	journal   *Journal
	control   *os.File
	mu        sync.Mutex
	wake      chan struct{}
	prepared  bool
	ready     map[string]string
	sequences map[string]uint64
	finals    map[string]bool
	final     bool
	start     time.Time
	err       error
	closeOnce sync.Once
	closeErr  error
}

// StartPeer uses the existing executable's benchmark subcommand and protocol.
func StartPeer(
	ctx context.Context,
	plan PeerPlan,
	directory string,
	j *Journal,
	observe func(PeerRecord, json.RawMessage) error,
) (*ExternalPeer, error) {
	if plan.Run == "" || plan.Experiment == "" || len(plan.Roles) == 0 {
		return nil, errors.New("incomplete external peer identity")
	}
	digest, err := FileSHA256(plan.Manifest)
	if err != nil {
		return nil, err
	}
	if digest != plan.ManifestSHA256 {
		return nil, errors.New("external corpus manifest digest mismatch")
	}
	rawManifest, err := os.ReadFile(plan.Manifest)
	if err != nil {
		return nil, err
	}
	var envelope struct {
		DurationNS int64 `json:"duration_ns"`
	}
	if err = json.Unmarshal(rawManifest, &envelope); err != nil {
		return nil, err
	}
	if plan.DurationNS <= 0 || envelope.DurationNS != plan.DurationNS {
		return nil, errors.New(
			"external manifest duration differs from the declared trial window",
		)
	}
	p := &ExternalPeer{
		plan:      plan,
		journal:   j,
		wake:      make(chan struct{}, 1),
		ready:     map[string]string{},
		sequences: map[string]uint64{},
		finals:    map[string]bool{},
	}
	roles := make(map[string]PeerRole)
	args := []string{
		"benchmark",
		"--manifest",
		plan.Manifest,
		"--run-id",
		plan.Run,
	}
	for _, r := range plan.Roles {
		if r.ID == "" || r.Target == "" || r.Endpoint == "" ||
			roles[r.ID].ID != "" {
			return nil, errors.New(
				"missing or duplicate external role identity",
			)
		}
		switch r.Kind {
		case "upstream", "follower", "fetcher", "txpeer":
		default:
			return nil, errors.New("unknown external peer role")
		}
		roles[r.ID] = r
		args = append(args, "--endpoint", r.ID+"="+r.Endpoint)
	}
	plan.Process.Arguments = args
	read, write, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	p.control = write
	proc, err := StartProcess(
		ctx,
		plan.Process,
		directory,
		j,
		read,
		func(record JSONRecord) error {
			var r PeerRecord
			if err := json.Unmarshal(record.Raw, &r); err != nil {
				return err
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			err := p.accept(r, roles)
			if err == nil {
				err = j.Append(
					plan.Process.Name+".peer",
					r.Session,
					r.Kind,
					r.At,
					map[string]any{
						"artifact":           record.Artifact,
						"frame":              record.Frame,
						"role":               r.Role,
						"peer_sequence":      r.Sequence,
						"process_generation": plan.Process.Generation,
					},
				)
			}
			if err == nil && observe != nil {
				err = observe(r, record.Raw)
			}
			p.err = errors.Join(p.err, err)
			select {
			case p.wake <- struct{}{}:
			default:
			}
			return err
		},
	)
	_ = read.Close()
	if err != nil {
		_ = write.Close()
		return nil, err
	}
	p.Process = proc
	return p, nil
}

func (p *ExternalPeer) accept(r PeerRecord, roles map[string]PeerRole) error {
	if r.Version != 1 || r.Run != p.plan.Run ||
		r.Experiment != p.plan.Experiment ||
		r.At.IsZero() ||
		r.Kind == "" {
		return errors.New("external peer record identity mismatch")
	}
	switch r.Kind {
	case "prepared":
		if p.prepared || r.ManifestSHA256 != p.plan.ManifestSHA256 {
			return errors.New(
				"external peer prepared a different or duplicate corpus",
			)
		}
		p.prepared = true
	case "ready":
		if roles[r.Role].ID == "" || p.ready[r.Role] != "" ||
			r.Endpoint != roles[r.Role].Endpoint {
			return errors.New("unexpected or duplicate external ready role")
		}
		p.ready[r.Role] = r.Endpoint
	case "source_final":
		s := r.Stats
		if roles[r.Role].ID == "" || p.finals[r.Role] || s == nil ||
			s.Produced == nil || s.Delivered == nil || s.Dropped == nil || s.Discarded == nil ||
			!s.Finalized ||
			*s.Produced != *s.Delivered ||
			*s.Dropped != 0 ||
			*s.Discarded != 0 ||
			*s.Delivered != p.sequences[r.Role] {
			return errors.New("external peer source finalization is incomplete")
		}
		p.finals[r.Role] = true
	case "final":
		if p.final || r.Complete == nil || !*r.Complete {
			return errors.New("external peer recording is incomplete")
		}
		p.final = true
	default:
		if r.Sequence != 0 {
			if roles[r.Role].ID == "" || p.finals[r.Role] ||
				r.Sequence != p.sequences[r.Role]+1 {
				return errors.New("external peer observation sequence gap")
			}
			p.sequences[r.Role] = r.Sequence
		}
	}
	return nil
}

// WaitReady waits for actual role readiness, not a successful generator exit.
func (p *ExternalPeer) WaitReady(ctx context.Context) error {
	for {
		p.mu.Lock()
		err := p.err
		ready := p.prepared && len(p.ready) == len(p.plan.Roles)
		p.mu.Unlock()
		if err != nil {
			return err
		}
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.Process.done:
			return errors.Join(
				errors.New("external peer exited before readiness"),
				p.Process.Wait(ctx),
			)
		case <-p.wake:
		}
	}
}

// Start selects the declared absolute start while keeping control input open.
func (p *ExternalPeer) Start(at time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	if !p.prepared || len(p.ready) != len(p.plan.Roles) {
		return errors.New("external peer not ready")
	}
	if !p.start.IsZero() || at.IsZero() || !at.After(time.Now()) {
		return errors.New("external peer requires one future start")
	}
	if err := json.NewEncoder(p.control).Encode(map[string]any{"version": 1, "kind": "start", "run": p.plan.Run, "start": at.UTC()}); err != nil {
		return err
	}
	p.start = at
	return nil
}

// Finish waits for a normal full-duration completion and every source footer.
func (p *ExternalPeer) Finish(ctx context.Context) error {
	err := p.Process.Wait(ctx)
	err = errors.Join(err, p.closeInput())
	exitedAt, exited := p.Process.CompletionTime()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.start.IsZero() || !exited ||
		exitedAt.Before(p.start.Add(time.Duration(p.plan.DurationNS))) {
		err = errors.Join(
			err,
			errors.New(
				"external peer exited before its declared offer window ended",
			),
		)
	}
	if !p.prepared || !p.final || len(p.finals) != len(p.plan.Roles) {
		err = errors.Join(err, errors.New("external peer missing finalization"))
	}
	return errors.Join(err, p.err)
}

// Abort is cleanup only. It cannot produce a successful peer recording.
func (p *ExternalPeer) Abort(ctx context.Context) error {
	return errors.Join(p.closeInput(), p.Process.Stop(ctx))
}

func (p *ExternalPeer) closeInput() error {
	p.closeOnce.Do(func() { p.closeErr = p.control.Close() })
	return p.closeErr
}
