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

package benchci

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"reflect"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// MonitoredTransaction is an actual member of one atomic LocalTxMonitor
// snapshot. CBORBytes is the standalone transaction encoding, not node capacity.
type MonitoredTransaction struct {
	ID             string `json:"id"`
	CBORBytes      uint64 `json:"cbor_bytes"`
	CBORSHA256     string `json:"cbor_sha256"`
	IdentitySource string `json:"identity_source"`
}

// MonitoredMempool retains native counters separately from common CBOR bytes.
// Location classifies the acquisition bracket, not subsequent collection time.
// These periodic snapshots do not replace native mutation timing observations.
type MonitoredMempool struct {
	Sample          experiment.MempoolSample `json:"sample"`
	Location        string                   `json:"location"`
	LatenessNS      int64                    `json:"lateness_ns"`
	CommonCBORBytes uint64                   `json:"common_cbor_bytes"`
	Transactions    []MonitoredTransaction   `json:"transactions"`
}

// ReduceMonitoredMempool checks completeness and derives bytes from the exact
// acquired membership. Native byte accounting can legitimately differ.
func ReduceMonitoredMempool(
	sample experiment.MempoolSample,
	window MeasurementWindow,
) (MonitoredMempool, error) {
	var result MonitoredMempool
	if !window.valid() || !sample.Complete || sample.Error != "" ||
		sample.Sequence == 0 ||
		sample.Endpoint == "" ||
		sample.Identity.PID <= 0 ||
		sample.Identity.StartTicks == 0 ||
		sample.Identity.BootID == "" ||
		sample.Identity.Attestation != "running-image" ||
		sample.ScheduledNS < 0 ||
		sample.ReadStartNS < sample.ScheduledNS ||
		sample.AcquireStartNS < sample.ReadStartNS ||
		sample.AcquireEndNS < sample.AcquireStartNS ||
		sample.ReadEndNS < sample.AcquireEndNS ||
		uint64(len(sample.Transactions)) != uint64(sample.Count) ||
		(sample.AcquiredSlot == nil) == (sample.SlotUnavailable == "") {
		return result, errors.New("invalid or incomplete atomic mempool sample")
	}
	result.Sample, result.LatenessNS = sample, sample.ReadStartNS-sample.ScheduledNS
	result.Location = "boundary"
	switch {
	case sample.AcquireStartNS >= window.StartNS && sample.AcquireEndNS < window.EndNS:
		result.Location = "inside"
	case sample.AcquireEndNS < window.StartNS:
		result.Location = "before"
	case sample.AcquireStartNS >= window.EndNS:
		result.Location = "after"
	}
	seen := make(map[string]bool)
	for _, raw := range sample.Transactions {
		id, origin, err := transactionCBORIdentity(raw)
		if err != nil {
			return MonitoredMempool{}, err
		}
		if seen[id] ||
			uint64(len(raw)) > math.MaxUint64-result.CommonCBORBytes {
			return MonitoredMempool{}, errors.New(
				"duplicate mempool transaction or byte overflow",
			)
		}
		seen[id] = true
		size := uint64(len(raw))
		result.CommonCBORBytes += size
		digest := sha256.Sum256(raw)
		result.Transactions = append(result.Transactions, MonitoredTransaction{
			ID: id, CBORBytes: size, CBORSHA256: hex.EncodeToString(digest[:]), IdentitySource: origin,
		})
	}
	return result, nil
}

func (n *resourceNodeCapture) observeMempool(row experiment.Record) error {
	plan := n.plan.MempoolSampling
	if plan == nil || n.plan.NtC == "" || n.mempoolFinal {
		return errors.New("undeclared or finalized mempool sampler")
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	switch row.Kind {
	case "mempool.sampler.start":
		if err := requiredResourceFields(row.Data, "endpoint", "plan", "controller_elapsed_ns"); err != nil {
			return err
		}
		var data struct {
			Endpoint string                     `json:"endpoint"`
			Plan     experiment.MempoolSampling `json:"plan"`
			StartNS  int64                      `json:"controller_elapsed_ns"`
		}
		if err := json.Unmarshal(row.Data, &data); err != nil {
			return err
		}
		if n.mempoolStart != nil || data.Endpoint != n.plan.NtC ||
			data.Plan != *plan ||
			data.StartNS < 0 ||
			data.StartNS > row.ElapsedNS {
			return errors.New("invalid mempool sampler declaration")
		}
		n.mempoolStart = &data.StartNS
	case "mempool.sample":
		if err := requiredResourceFields(row.Data, "identity", "sequence", "endpoint", "scheduled_ns", "read_start_ns",
			"acquire_start_ns", "acquire_end_ns", "read_end_ns", "native_capacity_bytes", "native_size_bytes",
			"native_count", "transactions", "complete"); err != nil {
			return err
		}
		var sample experiment.MempoolSample
		if err := json.Unmarshal(row.Data, &sample); err != nil {
			return err
		}
		index := int64(len(n.mempoolSamples))
		if n.mempoolStart == nil ||
			index > (math.MaxInt64-*n.mempoolStart)/plan.PeriodNS ||
			sample.Sequence != uint64(index)+1 ||
			sample.Endpoint != n.plan.NtC ||
			!reflect.DeepEqual(sample.Identity, n.result.Identity) ||
			sample.ScheduledNS != *n.mempoolStart+index*plan.PeriodNS ||
			sample.ReadEndNS > row.ElapsedNS ||
			sample.ReadEndNS-sample.ReadStartNS > plan.ReadTimeoutNS ||
			index > 0 &&
				sample.ReadStartNS < n.mempoolSamples[index-1].ReadEndNS {
			return errors.New(
				"mempool sample differs from its identity, order, schedule or read budget",
			)
		}
		n.mempoolSamples = append(n.mempoolSamples, sample)
	case "mempool.sampler.final":
		if err := requiredResourceFields(row.Data, "samples", "complete"); err != nil {
			return err
		}
		var data struct {
			Samples  uint64 `json:"samples"`
			Complete bool   `json:"complete"`
			Error    string `json:"error"`
		}
		if err := json.Unmarshal(row.Data, &data); err != nil {
			return err
		}
		if n.mempoolStart == nil || !data.Complete || data.Error != "" ||
			data.Samples == 0 ||
			data.Samples != uint64(len(n.mempoolSamples)) {
			return errors.New("incomplete mempool sampler population")
		}
		n.mempoolFinal = true
	}
	return nil
}

func (n *resourceNodeCapture) finishMempool(window MeasurementWindow) error {
	if n == nil {
		return errors.New("missing resource capture for mempool finalization")
	}
	if n.plan.MempoolSampling == nil {
		return nil
	}
	if !n.mempoolFinal {
		return errors.New("missing completed mempool sampler")
	}
	inside := 0
	for _, sample := range n.mempoolSamples {
		if !sample.Complete {
			if len(sample.Transactions) != 0 || sample.AcquireStartNS != 0 ||
				sample.AcquireEndNS != 0 ||
				sample.CapacityBytes != 0 ||
				sample.SizeBytes != 0 ||
				sample.Count != 0 ||
				sample.AcquiredSlot != nil {
				return errors.New(
					"absent endpoint has unexpected acquired mempool state",
				)
			}
			unavailable, err := n.unavailableRead(
				"mempool",
				sample.UnavailableAction,
				sample.UnavailableKind,
				sample.Error,
				sample.Sequence,
				sample.ScheduledNS,
				ReadBracket{
					StartNS: sample.ReadStartNS,
					EndNS:   sample.ReadEndNS,
				},
				window,
			)
			if err != nil {
				return err
			}
			n.result.UnavailableSamplerReads = append(
				n.result.UnavailableSamplerReads,
				unavailable,
			)
			continue
		}
		if sample.UnavailableAction != "" || sample.UnavailableKind != "" {
			return errors.New(
				"complete mempool read cannot claim endpoint absence",
			)
		}
		result, err := ReduceMonitoredMempool(sample, window)
		if err != nil {
			return err
		}
		if result.Location == "inside" {
			inside++
		}
		n.result.MempoolSamples = append(n.result.MempoolSamples, result)
	}
	if inside == 0 {
		return errors.New(
			"no complete mempool acquisition inside measurement window",
		)
	}
	return nil
}
