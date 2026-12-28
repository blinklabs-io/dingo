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

package cardano

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
)

// dijkstraPerasRoundLength is the Peras round length, in slots, that
// ouroboros-consensus gives the Dijkstra era's EraParams
// (Ouroboros.Consensus.Peras.Params.dijkstraPerasRoundLength).
const dijkstraPerasRoundLength = 90

// cardanoEra names an era of the Cardano hard fork combinator, with the
// lowest major protocol version that opens it.
type cardanoEra struct {
	name       string
	protVerLow uint64
}

var shelleyBasedEras = []cardanoEra{
	{"shelley", 2},
	{"allegra", 3},
	{"mary", 4},
	{"alonzo", 5},
	{"babbage", 7},
	{"conway", 9},
	{"dijkstra", 12},
}

// DebugLedgerConfigCBOR returns the result of the top-level local state query
// Debug Ledger Config in cardano-node's node-to-client encoding: the hard fork
// combinator ledger config, a two-element array of the era-parameters shape
// and the per-era partial ledger configs, for Byron through Dijkstra. Every
// value comes from the node configuration and its genesis files; with no
// Dijkstra genesis file it uses cardano-node's built-in empty Dijkstra genesis,
// as the reference node does.
func (c *CardanoNodeConfig) DebugLedgerConfigCBOR() ([]byte, error) {
	if c.byronGenesis == nil || c.shelleyGenesis == nil ||
		c.alonzoGenesis == nil || c.conwayGenesis == nil {
		return nil, errors.New(
			"debug ledger config: Byron, Shelley, Alonzo and " +
				"Conway genesis are required",
		)
	}
	sg := c.shelleyGenesis
	if sg.ActiveSlotsCoeff.Rat == nil || sg.SlotLength.Rat == nil ||
		sg.ActiveSlotsCoeff.Sign() <= 0 {
		return nil, errors.New(
			"debug ledger config: Shelley genesis has no active " +
				"slot coefficient or slot length",
		)
	}
	k, err := natural(int64(sg.SecurityParam))
	if err != nil {
		return nil, err
	}
	byronK, err := natural(int64(c.byronGenesis.ProtocolConsts.K))
	if err != nil {
		return nil, err
	}
	byronSlotMs, err := natural(
		int64(c.byronGenesis.BlockVersionData.SlotDuration),
	)
	if err != nil {
		return nil, err
	}
	epochLength, err := natural(int64(sg.EpochLength))
	if err != nil {
		return nil, err
	}
	stability := ceilKOverF(3, k, sg.ActiveSlotsCoeff.Rat)
	randomness := ceilKOverF(4, k, sg.ActiveSlotsCoeff.Rat)
	shelleySlotMs, err := ratToInteger(sg.SlotLength.Rat, 1000)
	if err != nil {
		return nil, fmt.Errorf(
			"debug ledger config: Shelley slot length: %w",
			err,
		)
	}
	var w cborWriter
	w.array(2)
	// History.Shape: one EraParams per era.
	w.array(1 + uint64(len(shelleyBasedEras)))
	writeEraParams(
		&w,
		10*byronK,
		byronSlotMs,
		2*byronK,
		false,
	)
	for _, era := range shelleyBasedEras {
		writeEraParams(
			&w,
			epochLength,
			shelleySlotMs,
			stability,
			era.name == "dijkstra",
		)
	}
	// PerEraLedgerConfig.
	w.array(1 + uint64(len(shelleyBasedEras)))
	if err := c.writeByronPartialLedgerConfig(&w); err != nil {
		return nil, err
	}
	compactGenesis, err := encodeCompactShelleyGenesis(sg)
	if err != nil {
		return nil, err
	}
	networkID, err := shelleyNetworkID(sg.NetworkId)
	if err != nil {
		return nil, err
	}
	for i, era := range shelleyBasedEras {
		w.array(13)
		w.raw(compactGenesis)
		w.nat(int64(sg.SlotsPerKESPeriod))
		w.uint(stability)
		w.uint(randomness)
		w.uint(k)
		w.nat(int64(sg.MaxKESEvolutions))
		w.nat(int64(sg.UpdateQuorum))
		w.uint(sg.MaxLovelaceSupply)
		if err := w.rat(sg.ActiveSlotsCoeff.Rat, true); err != nil {
			return nil, err
		}
		w.uint(networkID)
		w.utcTime(sg.SystemStart)
		if err := c.writeTranslationContext(&w, era.name); err != nil {
			return nil, err
		}
		if i+1 < len(shelleyBasedEras) {
			c.writeTrigger(&w, shelleyBasedEras[i+1])
		} else {
			// TriggerHardForkNotDuringThisExecution: the last known era.
			w.array(1)
			w.uint(2)
		}
	}
	if w.err != nil {
		return nil, w.err
	}
	return w.Bytes(), nil
}

// writeEraParams writes an EraParams (Ouroboros.Consensus.HardFork.History.
// EraParams): epoch size, slot length in milliseconds, a StandardSafeZone and
// the genesis window, which equals the safe zone for every Cardano era.
func writeEraParams(
	w *cborWriter,
	epochSize, slotMs, safeZone uint64,
	peras bool,
) {
	if peras {
		w.array(5)
	} else {
		w.array(4)
	}
	w.uint(epochSize)
	w.uint(slotMs)
	// StandardSafeZone still carries the retired safeBeforeEpoch as [0].
	w.array(3)
	w.uint(0)
	w.uint(safeZone)
	w.array(1)
	w.uint(0)
	w.uint(safeZone)
	if peras {
		w.uint(dijkstraPerasRoundLength)
	}
}

// writeTrigger writes the TriggerHardFork out of an era into next: a
// configured Test<Era>HardForkAtEpoch, otherwise next's lowest major protocol
// version.
func (c *CardanoNodeConfig) writeTrigger(w *cborWriter, next cardanoEra) {
	w.array(2)
	if epoch, ok := c.HardForkEpoch(next.name); ok {
		w.uint(1)
		w.uint(epoch)
		return
	}
	w.uint(0)
	w.uint(next.protVerLow)
}

func (c *CardanoNodeConfig) writeTranslationContext(
	w *cborWriter,
	era string,
) error {
	switch era {
	case "shelley":
		// FromByronTranslationContext.
		sg := c.shelleyGenesis
		w.array(3)
		if err := writeGenDelegs(w, sg.GenDelegs); err != nil {
			return err
		}
		if err := writeShelleyGenesisPParams(w, sg); err != nil {
			return err
		}
		w.uint(sg.MaxLovelaceSupply)
	case "alonzo":
		return writeAlonzoGenesis(w, c)
	case "conway":
		return writeConwayGenesis(w, c)
	case "dijkstra":
		return writeDijkstraGenesis(w, c.dijkstraGenesis)
	default:
		// NoGenesis: Allegra, Mary and Babbage carry no translation context.
		w.null()
	}
	return nil
}

func shelleyNetworkID(id string) (uint64, error) {
	switch id {
	case "Testnet":
		return 0, nil
	case "Mainnet":
		return 1, nil
	default:
		return 0, fmt.Errorf(
			"debug ledger config: unknown Shelley network id %q", id,
		)
	}
}

// ceilKOverF returns ceiling(n*k/f), the Shelley stability windows.
func ceilKOverF(n, k uint64, f *big.Rat) uint64 {
	q := new(big.Rat).Quo(
		new(big.Rat).SetInt(new(big.Int).SetUint64(n*k)),
		f,
	)
	num := q.Num()
	den := q.Denom()
	res, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	if rem.Sign() != 0 {
		res.Add(res, big.NewInt(1))
	}
	return res.Uint64()
}

// ratToInteger returns r*scale, which must be a non-negative integer.
func ratToInteger(r *big.Rat, scale int64) (uint64, error) {
	v := new(big.Rat).Mul(r, big.NewRat(scale, 1))
	if !v.IsInt() || v.Sign() < 0 || !v.Num().IsUint64() {
		return 0, fmt.Errorf("%s is not a whole number of 1/%d units", r, scale)
	}
	return v.Num().Uint64(), nil
}

// utcTime writes a UTCTime as cardano-binary encodes it: year, day of year
// and picoseconds since midnight.
func (w *cborWriter) utcTime(t time.Time) {
	utc := t.UTC()
	h, m, s := utc.Clock()
	w.array(3)
	w.nat(int64(utc.Year()))
	w.nat(int64(utc.YearDay()))
	w.nat(
		(int64(h)*3600+int64(m)*60+int64(s))*1_000_000_000_000 +
			int64(utc.Nanosecond())*1000,
	)
}

// writeHashKeyedMap writes a CBOR map whose keys are hex-encoded hashes,
// sorted by their bytes, as Haskell's Map orders a hash key.
func writeHashKeyedMap[V any](
	w *cborWriter,
	m map[string]V,
	value func(V) error,
) error {
	type entry struct {
		key []byte
		val V
	}
	entries := make([]entry, 0, len(m))
	for k, v := range m {
		kb, err := hex.DecodeString(k)
		if err != nil {
			return fmt.Errorf("decode hash %q: %w", k, err)
		}
		entries = append(entries, entry{kb, v})
	}
	slices.SortFunc(entries, func(a, b entry) int {
		return bytes.Compare(a.key, b.key)
	})
	w.mapHeader(uint64(len(entries)))
	for _, e := range entries {
		w.bytes(e.key)
		if err := value(e.val); err != nil {
			return err
		}
	}
	return nil
}

func writeGenDelegs(w *cborWriter, delegs map[string]map[string]string) error {
	return writeHashKeyedMap(w, delegs, func(v map[string]string) error {
		delegate, err := hex.DecodeString(v["delegate"])
		if err != nil {
			return fmt.Errorf("decode genesis delegate: %w", err)
		}
		vrf, err := hex.DecodeString(v["vrf"])
		if err != nil {
			return fmt.Errorf("decode genesis delegate VRF key hash: %w", err)
		}
		w.array(2)
		w.bytes(delegate)
		w.bytes(vrf)
		return nil
	})
}

func writeRats(w *cborWriter, rats ...*cbor.Rat) error {
	for _, r := range rats {
		if r == nil || r.Rat == nil {
			return errors.New(
				"debug ledger config: genesis rational is missing",
			)
		}
		if err := w.rat(r.Rat, true); err != nil {
			return err
		}
	}
	return nil
}

func writeCostModel(w *cborWriter, values []int64) {
	w.array(uint64(len(values)))
	for _, v := range values {
		w.int(v)
	}
}

// cborWriter writes CBOR with each length known up front, as cardano-binary
// does, so that maps keep the key order the caller gives them.
type cborWriter struct {
	bytes.Buffer
	err error
}

func (w *cborWriter) head(major byte, n uint64) {
	switch {
	case n < 24:
		w.WriteByte(major<<5 | byte(n))
	case n <= math.MaxUint8:
		w.WriteByte(major<<5 | 24)
		w.WriteByte(byte(n))
	case n <= math.MaxUint16:
		w.WriteByte(major<<5 | 25)
		w.Write(binary.BigEndian.AppendUint16(nil, uint16(n)))
	case n <= math.MaxUint32:
		w.WriteByte(major<<5 | 26)
		w.Write(binary.BigEndian.AppendUint32(nil, uint32(n)))
	default:
		w.WriteByte(major<<5 | 27)
		w.Write(binary.BigEndian.AppendUint64(nil, n))
	}
}

func (w *cborWriter) uint(n uint64) { w.head(0, n) }

func (w *cborWriter) int(n int64) {
	if n < 0 {
		//nolint:gosec // n is negative, so -(n+1) is in [0, MaxInt64]
		w.head(1, uint64(-(n + 1)))
		return
	}
	w.head(0, uint64(n))
}

// nat writes a value the ledger holds as a natural number. A negative value
// fails the whole encoding through err rather than at each call site.
func (w *cborWriter) nat(n int64) {
	v, err := natural(n)
	if err != nil && w.err == nil {
		w.err = err
	}
	w.uint(v)
}

// natural returns n as a natural number.
func natural(n int64) (uint64, error) {
	if n < 0 {
		return 0, fmt.Errorf("debug ledger config: negative value %d", n)
	}
	return uint64(n), nil
}

func (w *cborWriter) bytes(b []byte) {
	w.head(2, uint64(len(b)))
	w.Write(b)
}

func (w *cborWriter) text(s string) {
	w.head(3, uint64(len(s)))
	w.WriteString(s)
}

// variableList writes a list of n items as cardano-ledger-binary's encodeList
// does: definite-length up to 23 items, indefinite-length past that.
func (w *cborWriter) variableList(n int, items func()) {
	if n > 23 {
		w.WriteByte(0x9f)
		items()
		w.WriteByte(0xff)
		return
	}
	w.array(uint64(n)) // #nosec G115 -- n is a slice length
	items()
}

func (w *cborWriter) array(n uint64)     { w.head(4, n) }
func (w *cborWriter) mapHeader(n uint64) { w.head(5, n) }
func (w *cborWriter) tag(n uint64)       { w.head(6, n) }
func (w *cborWriter) null()              { w.WriteByte(0xf6) }
func (w *cborWriter) raw(b []byte)       { w.Write(b) }

// rat writes a reduced rational as [numerator, denominator], under tag 30
// when tagged. Only ratios of 64-bit integers occur in genesis parameters.
func (w *cborWriter) rat(r *big.Rat, tagged bool) error {
	if !r.Num().IsInt64() || !r.Denom().IsUint64() {
		return fmt.Errorf("debug ledger config: rational %s out of range", r)
	}
	if tagged {
		w.tag(30)
	}
	w.array(2)
	w.int(r.Num().Int64())
	w.uint(r.Denom().Uint64())
	return nil
}
