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

package stakeproof

import (
	"context"
	"fmt"
	"io"
	"maps"

	"github.com/blinklabs-io/gouroboros/ledger/common"
)

// ShelleyChain is an in-memory verifier for the first three mainnet
// Shelley marks, before payments for nonempty pool performance. The
// authenticated Byron tip has no prior stake accounts or base outputs.
type ShelleyChain struct {
	point Point
	state *replay
}

type shelleyHistory struct {
	registered map[Credential]bool
	retirement map[PoolID]uint64
	refunds    map[PoolID]Credential
}

func (s *shelleyHistory) observe(cert common.Certificate) {
	switch c := cert.(type) {
	case *common.StakeRegistrationCertificate:
		s.registered[credential(c.StakeCredential)] = true
	case *common.StakeDeregistrationCertificate:
		delete(s.registered, credential(c.StakeCredential))
	case *common.PoolRegistrationCertificate:
		id := PoolID(c.Operator)
		delete(s.retirement, id)
		s.refunds[id] = credential(c.RewardAccountCredential())
	case *common.PoolRetirementCertificate:
		s.retirement[PoolID(c.PoolKeyHash)] = c.Epoch
	}
}

// NewShelleyChain starts from an independently authenticated last Byron
// header. The zero-stake starting state is implicit in this mainnet profile.
func NewShelleyChain(byronTip Hash) *ShelleyChain {
	p := Point{Target: 209, Slot: firstSlot - 1, Header: byronTip}
	r := newReplay(&checkpoint{state: build(nil, nil)}, Mark{})
	r.history = &shelleyHistory{
		registered: make(map[Credential]bool),
		retirement: make(map[PoolID]uint64),
		refunds:    make(map[PoolID]Credential),
	}
	return &ShelleyChain{point: p, state: r}
}

// Point identifies the last applied block and the next target epoch.
func (s *ShelleyChain) Point() Point { return s.point }

// Follow derives the marks of one or more consecutive proofs. It returns
// a new state only after the entire chain reaches the authenticated end.
// The old state can be retried or retained as a rollback point.
func (s *ShelleyChain) Follow(
	ctx context.Context,
	end Hash,
	links ...io.Reader,
) (*ShelleyChain, []Distribution, error) {
	if len(links) == 0 || end == (Hash{}) {
		return nil, nil, ErrInvalid
	}
	r := s.state.copyShelley()
	p := s.point
	var marks []Distribution
	for i, link := range links {
		_, mark, err := p.linkProfile()
		if err != nil {
			return nil, nil, err
		}
		r.mark = mark
		p, err = readLink(
			ctx,
			link,
			p,
			func(slot uint64, crossing bool, b *blockProof, _ []byte) error {
				if crossing {
					d, err := r.rotateShelley()
					if err != nil {
						return err
					}
					marks = append(marks, d)
				}
				return r.block(slot, b.Bodies, nil)
			},
		)
		if err != nil {
			return nil, nil, fmt.Errorf("link %d: %w", i, err)
		}
	}
	if p.Header != end {
		return nil, nil, fmt.Errorf("%w: wrong chain endpoint", ErrInvalid)
	}
	return &ShelleyChain{point: p, state: r}, marks, nil
}

func (r *replay) copyShelley() *replay {
	cp := *r
	cp.state = build(nil, nil)
	cp.pools = maps.Clone(r.pools)
	cp.accounts = make(map[Credential]*balance, len(r.accounts))
	for k, v := range r.accounts {
		b := *v
		cp.accounts[k] = &b
	}
	cp.created = maps.Clone(r.created)
	cp.pointers = maps.Clone(r.pointers)
	cp.mir = maps.Clone(r.mir)
	cp.history = &shelleyHistory{
		registered: maps.Clone(r.history.registered),
		retirement: maps.Clone(r.history.retirement),
		refunds:    maps.Clone(r.history.refunds),
	}
	return &cp
}

func (r *replay) rotateShelley() (Distribution, error) {
	h := r.history
	// Unregistered MIR recipients must not carry a credit into a later
	// registration. Pointer stake depends on the live pointer map at SNAP.
	for owner, amount := range r.mir {
		if h.registered[owner] {
			if err := r.change(owner, amount, true); err != nil {
				return Distribution{}, err
			}
		}
	}
	clear(r.mir)
	for id, p := range r.pools {
		p.Stake = 0
		r.pools[id] = p
	}
	credit := func(a *balance, amount uint64) error {
		if a == nil || !a.delegated {
			return nil
		}
		p, ok := r.pools[a.pool]
		if !ok {
			return ErrInvalid
		}
		var err error
		p.Stake, err = add(p.Stake, amount)
		r.pools[a.pool] = p
		return err
	}
	for _, a := range r.accounts {
		if err := credit(a, a.amount); err != nil {
			return Distribution{}, err
		}
	}
	for _, o := range r.created {
		if o.pointer != nil {
			if owner, ok := r.pointers[*o.pointer]; ok {
				if err := credit(r.accounts[owner], o.coin); err != nil {
					return Distribution{}, err
				}
			}
		}
	}
	d, err := r.distribution()
	if err != nil {
		return Distribution{}, err
	}
	// POOLREAP follows SNAP. These epochs all use the Shelley genesis
	// deposit of 500 ada. A re-registration cancels a scheduled retirement.
	for id, epoch := range h.retirement {
		if epoch != r.mark.Epoch {
			continue
		}
		owner, ok := h.refunds[id]
		if !ok {
			return Distribution{}, ErrInvalid
		}
		if h.registered[owner] {
			if err := r.change(owner, 500_000_000, true); err != nil {
				return Distribution{}, err
			}
		}
		delete(r.pools, id)
		delete(h.refunds, id)
		delete(h.retirement, id)
	}
	for _, a := range r.accounts {
		if _, ok := r.pools[a.pool]; !ok {
			a.delegated = false
		}
	}
	return d, nil
}
