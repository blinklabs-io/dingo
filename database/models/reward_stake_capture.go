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

package models

// RewardPoolLiveStake is one pool's share of the live reward stake: the sum
// of the stake of the registered credentials delegated to it, with unfolded
// reward credits included, and how many there are.
type RewardPoolLiveStake struct {
	PoolKeyHash []byte
	Stake       uint64
	Delegators  uint64
	// Funded is how many of the Delegators hold a positive stake.
	Funded uint64
}

// RewardStakeCaptureBase is what an epoch-boundary stake capture reads
// instead of every credential: the per-pool totals as of the read and the
// credentials whose stake input may differ from the one stored for the
// preceding epoch.
type RewardStakeCaptureBase struct {
	// BaseEpoch is the epoch whose stored stake inputs Dirty is measured
	// against.
	BaseEpoch uint64
	// Pools lists every pool with a registered delegator.
	Pools []RewardPoolLiveStake
	// Dirty lists the credentials whose live row changed since the base
	// epoch's capture, those with unfolded reward credits, and those the
	// base epoch's stored set marks as a pool owner.
	Dirty []StakeCredentialRef
}
