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
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"

	"github.com/blinklabs-io/dingo/ledger/rewards"
	"github.com/blinklabs-io/gouroboros/ledger"
	"golang.org/x/crypto/blake2b"
)

const (
	compactDomain     = "dingo/stake/conway/checkpoint/1"
	compactLinkDomain = "dingo/stake/conway/blocks/1"
	endRows           = 255
	// NoStake marks an output without a Conway stake credential.
	NoStake = 2
)

// CompactPoint identifies the applied tip and the epoch containing it.
// The checkpoint authenticates the schedule, including on private networks.
type CompactPoint struct {
	Point
	Network uint32 `json:"network"`
	Start   uint64 `json:"start"`
	Length  uint64 `json:"length"`
}

// CompactReceipt describes an exported checkpoint. Only the point is
// needed by the operator packaging a link.
type CompactReceipt struct {
	CompactPoint
	Digest Hash `json:"digest"`
}

func (p CompactPoint) profile() (intervalProfile, error) {
	if p.Target < 3 || p.Target == math.MaxUint64 || p.Header == (Hash{}) ||
		p.Length == 0 || p.Length > (math.MaxUint64-p.Start)/2 || p.Slot < p.Start || p.Slot >= p.Start+p.Length {
		return intervalProfile{}, ErrInvalid
	}
	boundary := p.Start + p.Length
	if p.Network == mainnet {
		typ, m, err := p.Point.profile()
		if err != nil || typ != ledger.BlockTypeConway ||
			m.Boundary != boundary ||
			p.Length != epochLength {
			return intervalProfile{}, ErrInvalid
		}
	}
	return intervalProfile{
		typ:      ledger.BlockTypeConway,
		boundary: boundary,
		length:   p.Length,
		compact:  true,
	}, nil
}

// WriteCompactLink compresses a retained block range, exclusive of start
// and inclusive of the crossing block. Discard partial output on error.
func WriteCompactLink(
	ctx context.Context,
	w io.Writer,
	blocks io.Reader,
	start CompactPoint,
	end Hash,
) (err error) {
	profile, err := start.profile()
	if err != nil {
		return err
	}
	out, err := (Encoding{Zstd: true}).writer(w)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	if _, err = io.WriteString(out, compactLinkDomain); err != nil {
		return err
	}
	if err = binary.Write(out, order, start); err != nil {
		return err
	}
	next, err := walkInterval(ctx, blocks, start.Point, out, nil, profile)
	if err != nil {
		return err
	}
	if next.Header != end {
		return fmt.Errorf("%w: wrong compact endpoint", ErrInvalid)
	}
	return nil
}

// FrozenPool describes a pool in the reward snapshot, including its
// performance in the subsequent epoch. It may no longer be registered.
type FrozenPool struct {
	ID         PoolID     `json:"id"`
	Account    Credential `json:"account"`
	Margin     *big.Rat   `json:"margin"`
	Pledge     uint64     `json:"pledge"`
	Cost       uint64     `json:"cost"`
	Stake      uint64     `json:"stake"`
	OwnerStake uint64     `json:"owner_stake"`
	Produced   uint64     `json:"produced"`
	Members    uint64     `json:"members"`
}

// CompactBasis contains the registered pools at the tip and the frozen
// inputs for the next reward update. No calculated credits are accepted.
type CompactBasis struct {
	At                   CompactPoint `json:"at"`
	Pools                []PoolID     `json:"pools"`
	Snapshot             uint64       `json:"snapshot"`
	Window               uint64       `json:"window"`
	Reserves             uint64       `json:"reserves"`
	Treasury             uint64       `json:"treasury"`
	Fees                 uint64       `json:"fees"`
	MonetaryExpansion    *big.Rat     `json:"monetary_expansion"`
	TreasuryExpansion    *big.Rat     `json:"treasury_expansion"`
	Decentralization     *big.Rat     `json:"decentralization"`
	PledgeInfluence      *big.Rat     `json:"pledge_influence"`
	ActiveSlotsCoeff     *big.Rat     `json:"active_slots_coeff"`
	OptimalPoolCount     uint64       `json:"optimal_pool_count"`
	MaxLovelaceSupply    uint64       `json:"max_lovelace_supply"`
	ProtocolMajorVersion uint64       `json:"protocol_major_version"`
	Active               uint64       `json:"active"`
	Blocks               uint64       `json:"blocks"`
	Frozen               []FrozenPool `json:"frozen"`
}

// CompactSource enumerates a single pinned ledger view. Accounts emits
// registered accounts only. Outputs emits every live output in transaction
// ID and index order. Members emits the frozen delegators of the given pool.
type CompactSource struct {
	Basis    CompactBasis
	Accounts func(func(Account) error) error
	Outputs  func(func(Output) error) error
	Members  func(PoolID, func(Credential, uint64, bool) error) error
}

func (b *CompactBasis) parameters() rewards.Parameters {
	return rewards.Parameters{
		MonetaryExpansion: b.MonetaryExpansion, TreasuryExpansion: b.TreasuryExpansion,
		Decentralization: b.Decentralization, PledgeInfluence: b.PledgeInfluence,
		ActiveSlotsCoeff: b.ActiveSlotsCoeff, OptimalPoolCount: b.OptimalPoolCount,
		EpochLength: b.At.Length, MaxLovelaceSupply: b.MaxLovelaceSupply,
		ProtocolMajorVersion: b.ProtocolMajorVersion,
	}
}

func (b *CompactBasis) validate() error {
	if _, err := b.At.profile(); err != nil {
		return err
	}
	if b.Snapshot != b.At.Target-3 || b.ProtocolMajorVersion < 8 || b.ProtocolMajorVersion > 11 ||
		b.MonetaryExpansion == nil || b.TreasuryExpansion == nil ||
		b.ActiveSlotsCoeff == nil || b.PledgeInfluence == nil ||
		b.OptimalPoolCount == 0 ||
		b.MaxLovelaceSupply == 0 ||
		(b.At.Network == mainnet && b.Window != 172800) {
		return fmt.Errorf("%w: unsupported Conway reward basis", ErrInvalid)
	}
	remaining := b.Active
	seen := make(map[PoolID]struct{}, len(b.Frozen))
	for _, pool := range b.Frozen {
		if _, ok := seen[pool.ID]; ok || pool.Margin == nil || pool.Account.Tag > 1 ||
			pool.Stake > remaining ||
			pool.OwnerStake > pool.Stake {
			return fmt.Errorf("%w: invalid frozen pool", ErrInvalid)
		}
		seen[pool.ID] = struct{}{}
		remaining -= pool.Stake
	}
	if remaining != 0 {
		return fmt.Errorf("%w: incomplete active stake", ErrInvalid)
	}
	return nil
}

// WriteCompactCheckpoint writes the versioned projection and returns a
// BLAKE2b-256 digest of the exact compressed file. Authenticate this digest
// from the trusted ledger. A digest from the serving peer is insufficient.
func WriteCompactCheckpoint(w io.Writer, src CompactSource) (Hash, error) {
	if err := src.Basis.validate(); err != nil {
		return Hash{}, err
	}
	if src.Accounts == nil || src.Outputs == nil || src.Members == nil {
		return Hash{}, ErrInvalid
	}
	h, err := blake2b.New256(nil)
	if err != nil {
		return Hash{}, err
	}
	z, err := (Encoding{Zstd: true}).writer(io.MultiWriter(w, h))
	if err != nil {
		return Hash{}, err
	}
	bw := bufio.NewWriterSize(z, 64<<10)
	err = src.write(bw)
	if err = errors.Join(err, bw.Flush(), z.Close()); err != nil {
		return Hash{}, err
	}
	return Hash(h.Sum(nil)), nil
}

func (src *CompactSource) write(w *bufio.Writer) error {
	if _, err := w.WriteString(compactDomain); err != nil {
		return err
	}
	// Only the small pool-level metadata is JSON. The line terminator
	// delimits it without depending on a decoder's read-ahead.
	if err := json.NewEncoder(w).Encode(src.Basis); err != nil {
		return err
	}
	var row [73]byte
	err := src.Accounts(func(a Account) error {
		if a.Pending != 0 || a.Owner.Tag > 1 {
			return ErrInvalid
		}
		row[0] = a.Owner.Tag
		copy(row[1:29], a.Owner.Hash[:])
		order.PutUint64(row[29:37], a.Rewards)
		row[37] = 0
		n := 38
		if a.Pool != nil {
			row[37] = 1
			copy(row[38:66], a.Pool[:])
			n = 66
		}
		_, err := w.Write(row[:n])
		return err
	})
	if err != nil {
		return err
	}
	if err = w.WriteByte(endRows); err != nil {
		return err
	}
	var prev ref
	var seen bool
	err = src.Outputs(func(o Output) error {
		k := ref{o.Tx, o.Index}
		if o.Owner.Tag > NoStake || (seen && !refBefore(prev, k)) {
			return ErrInvalid
		}
		prev, seen = k, true
		row[0] = o.Owner.Tag
		copy(row[1:33], o.Tx[:])
		order.PutUint32(row[33:37], o.Index)
		order.PutUint64(row[37:45], o.Coin)
		n := 45
		if o.Owner.Tag != NoStake {
			copy(row[45:73], o.Owner.Hash[:])
			n = 73
		}
		_, err := w.Write(row[:n])
		return err
	})
	if err != nil {
		return err
	}
	if err = w.WriteByte(endRows); err != nil {
		return err
	}
	for _, p := range src.Basis.Frozen {
		var n, total, owners uint64
		err = src.Members(
			p.ID,
			func(c Credential, stake uint64, owner bool) error {
				if c.Tag > 1 || n >= p.Members || stake > p.Stake-total ||
					owner && c.Tag != 0 {
					return ErrInvalid
				}
				n++
				total += stake
				row[0] = c.Tag
				if owner {
					row[0] |= 0x80
					owners += stake
				}
				copy(row[1:29], c.Hash[:])
				order.PutUint64(row[29:37], stake)
				_, err := w.Write(row[:37])
				return err
			},
		)
		if err != nil {
			return err
		}
		if n != p.Members || total != p.Stake || owners != p.OwnerStake {
			return fmt.Errorf(
				"%w: incomplete reward pool %x",
				ErrInvalid,
				p.ID[:],
			)
		}
	}
	return nil
}

func refBefore(a, b ref) bool {
	return bytes.Compare(a.tx[:], b.tx[:]) < 0 ||
		(a.tx == b.tx && a.index < b.index)
}
