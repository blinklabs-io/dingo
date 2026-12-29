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

import (
	"errors"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/database/types"
	gcbor "github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ErrLeiosKeyWithoutProof is returned for a pool registration certificate whose
// Leios key has no possession proof. A stored key with no proof means a key
// that was verified when it registered and was read back from a ledger state
// snapshot, so a certificate must never produce one.
var ErrLeiosKeyWithoutProof = errors.New(
	"pool registration Leios key has no possession proof",
)

// CheckCertificateLeiosKey rejects a pool registration certificate whose Leios
// key carries no possession proof.
func CheckCertificateLeiosKey(cert *lcommon.PoolRegistrationCertificate) error {
	if cert.LeiosKey != nil && len(cert.LeiosKey.PossessionProof) == 0 {
		return ErrLeiosKeyWithoutProof
	}
	return nil
}

// PoolRewardAccount extracts the credential tag and pure 28-byte hash from a
// pool registration certificate's reward account.
//
// Background: PoolRegistrationCertificate.RewardAccount is AddrKeyHash
// ([28]byte), but the on-chain CBOR encodes the reward_account field as a
// 29-byte reward address (1 header byte + 28 hash bytes). fxamacker/cbor
// decodes a 29-byte bytestring into [28]byte by taking the first 28 bytes, so
// the struct field contains [header, hash_0..hash_26] — the last hash byte is
// lost and the header byte pollutes the stored value.
//
// This function decodes the raw cert CBOR (available via cert.Cbor()) to
// recover the full 29-byte reward address and returns both the credential type
// (0 = key hash, 1 = script hash) and the pure 28-byte stake credential hash.
//
// Fallback when raw CBOR is unavailable (e.g. genesis/JSON-sourced certs):
// the cert was parsed via UnmarshalJSON which correctly stores the pure
// 28-byte hash in RewardAccount, and only key-hash reward accounts appear in
// genesis, so tag=0 and cert.RewardAccount[:] are returned.
//
// Returns an error if rawCbor is non-empty but cannot be decoded correctly,
// to prevent storing a corrupted reward account hash.
func PoolRewardAccount(
	cert *lcommon.PoolRegistrationCertificate,
) (credentialTag uint8, hash []byte, err error) {
	rawCbor := cert.Cbor()
	if len(rawCbor) > 0 {
		// Legacy pool cert CBOR is a 10-field flat array:
		//   [cert_type, operator, vrf_keyhash, pledge, cost, margin,
		//    reward_account, pool_owners, relays, pool_metadata]
		// Dijkstra/Leios adds leios_key after vrf_keyhash, producing an
		// 11-field array and shifting reward_account from index 6 to 7.
		var raw []gcbor.RawMessage
		if _, decErr := gcbor.Decode(rawCbor, &raw); decErr != nil {
			return 0, nil, fmt.Errorf("decode pool cert CBOR: %w", decErr)
		}
		var rewardAccountIndex int
		switch len(raw) {
		case 10:
			rewardAccountIndex = 6
		case 11:
			rewardAccountIndex = 7
		default:
			return 0, nil, fmt.Errorf(
				"pool cert CBOR: got %d fields, want 10 or 11",
				len(raw),
			)
		}
		var rewardAddrBytes []byte
		if _, decErr := gcbor.Decode(
			raw[rewardAccountIndex],
			&rewardAddrBytes,
		); decErr != nil {
			return 0, nil, fmt.Errorf(
				"decode pool cert reward_account field: %w",
				decErr,
			)
		}
		if len(rewardAddrBytes) != 29 {
			return 0, nil, fmt.Errorf(
				"pool cert reward_account: got %d bytes, want 29",
				len(rewardAddrBytes),
			)
		}
		// High nibble 0xE = key-hash reward address, 0xF = script-hash reward address.
		// Any other value is invalid for a pool registration reward account.
		switch rewardAddrBytes[0] & 0xF0 {
		case 0xE0:
			credentialTag = 0
		case 0xF0:
			credentialTag = 1
		default:
			return 0, nil, fmt.Errorf(
				"pool cert reward_account: unexpected address header 0x%02X",
				rewardAddrBytes[0],
			)
		}
		return credentialTag, rewardAddrBytes[1:], nil // pure 28-byte hash
	}
	// JSON/genesis path: RewardAccount already holds the pure 28-byte hash
	// and genesis pools always use key-hash reward accounts.
	return 0, cert.RewardAccount[:], nil
}

// PoolRegistrationFromCertificate returns the registration a pool
// registration certificate applied at slot states: its keys, pledge, cost,
// margin, reward account, owners, relays and metadata. Row IDs, the deposit
// and the Leios key registration epoch are the caller's.
func PoolRegistrationFromCertificate(
	cert *lcommon.PoolRegistrationCertificate,
	slot uint64,
) (PoolRegistration, error) {
	if err := CheckCertificateLeiosKey(cert); err != nil {
		return PoolRegistration{}, err
	}
	rewardTag, rewardAccount, err := PoolRewardAccount(cert)
	if err != nil {
		return PoolRegistration{}, err
	}
	reg := PoolRegistration{
		Margin:                     &types.Rat{Rat: cert.Margin.Rat},
		VrfKeyHash:                 cert.VrfKeyHash[:],
		PoolKeyHash:                cert.Operator[:],
		RewardAccount:              rewardAccount,
		RewardAccountCredentialTag: rewardTag,
		Pledge:                     types.Uint64(cert.Pledge),
		Cost:                       types.Uint64(cert.Cost),
		AddedSlot:                  slot,
	}
	metadataPresent := cert.PoolMetadata != nil
	reg.MetadataPresent = &metadataPresent
	if metadataPresent {
		reg.MetadataUrl = cert.PoolMetadata.Url
		reg.MetadataHash = cert.PoolMetadata.Hash[:]
	}
	if cert.LeiosKey != nil {
		reg.LeiosKeyPublic = cert.LeiosKey.PublicKey
		reg.LeiosKeyPossessionProof = cert.LeiosKey.PossessionProof
	}
	for _, owner := range cert.PoolOwners {
		reg.Owners = append(reg.Owners, PoolRegistrationOwner{
			KeyHash: owner[:],
		})
	}
	for _, relay := range cert.Relays {
		relayType := relay.Type
		portPresent := relay.Port != nil
		r := PoolRegistrationRelay{Type: &relayType, PortPresent: &portPresent}
		if portPresent {
			r.Port = uint(*relay.Port)
		}
		if relay.Hostname != nil {
			r.Hostname = *relay.Hostname
		}
		r.Ipv4 = relay.Ipv4
		r.Ipv6 = relay.Ipv6
		reg.Relays = append(reg.Relays, r)
	}
	return reg, nil
}

// LedgerRelay returns the relay as the registration certificate stated it.
// The stored type decides the constructor: a SingleHostName registered
// without a port has exactly the fields of a MultiHostName. Only a row with
// no stored type has its constructor inferred from which fields are set.
func (r PoolRegistrationRelay) LedgerRelay() (lcommon.PoolRelay, error) {
	ret := lcommon.PoolRelay{}
	// The ledger's port may be 0, so the stored presence flag, not the
	// value, tells a port 0 from none.
	if r.HasPort() {
		if r.Port > math.MaxUint32 {
			return ret, fmt.Errorf("pool relay port out of range: %d", r.Port)
		}
		port := uint32(r.Port)
		ret.Port = &port
	}
	// A row written before the relay-type migration has no type and infers
	// it: an address relay from an address, else a name relay from a
	// non-empty hostname, SingleHostName with a port and MultiHostName
	// otherwise, which never carries one (multi_host_name = (2, dns_name)).
	// A SingleHostName with a null port (port / nil) wrote the same untyped
	// row, so PortPresenceKnown reports that row as unknown.
	switch {
	case r.Type != nil:
		ret.Type = *r.Type
	case r.Ipv4 != nil || r.Ipv6 != nil:
		ret.Type = lcommon.PoolRelayTypeSingleHostAddress
	case r.Hostname != "" && r.HasPort():
		ret.Type = lcommon.PoolRelayTypeSingleHostName
	case r.Hostname != "":
		ret.Type = lcommon.PoolRelayTypeMultiHostName
	}
	// A name constructor always carries its name: the ledger's DnsName may be
	// empty, and it still encodes as the empty text string.
	hostname := r.Hostname
	switch ret.Type {
	case lcommon.PoolRelayTypeSingleHostAddress:
		ret.Ipv4 = r.Ipv4
		ret.Ipv6 = r.Ipv6
	case lcommon.PoolRelayTypeSingleHostName:
		ret.Hostname = &hostname
	case lcommon.PoolRelayTypeMultiHostName:
		ret.Port = nil
		ret.Hostname = &hostname
	}
	return ret, nil
}
