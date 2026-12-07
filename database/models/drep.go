// Copyright 2025 Blink Labs Software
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

	"github.com/blinklabs-io/dingo/database/types"
)

var (
	ErrDrepNotFound = errors.New("drep not found")
	// ErrDrepActivityNotUpdated is returned when an
	// UpdateDRepActivity call matches no DRep record.
	ErrDrepActivityNotUpdated = errors.New(
		"drep activity not updated: no matching record",
	)
)

type Drep struct {
	AnchorURL     string
	Credential    []byte
	AnchorHash    []byte
	ID            uint
	AddedSlot     uint64
	CredentialTag uint8
	// Last activity epoch (vote, register, update).
	LastActivityEpoch uint64
	// Epoch when DRep expires (activity + inactivity).
	ExpiryEpoch uint64
	Active      bool
	// Delegators is the reverse membership set carried by Cardano DRepState.
	// During the Conway bootstrap phase it can differ from accounts' current
	// forward delegation fields and must be retained for deregistration.
	Delegators []StakeCredentialRef
}

// DrepDepositKey builds the map key that GetDrepLastRegistrationDeposits
// returns deposits under. A DRep is identified by the credential bytes
// together with their tag -- the same bytes can appear under a key-hash and
// a script-hash credential -- so both have to be in the key.
func DrepDepositKey(credentialTag uint8, credential []byte) string {
	return string([]byte{credentialTag}) + string(credential)
}

// DrepListRow carries a DRep and its list-ordering metadata.
type DrepListRow struct {
	Predefined        *uint64
	AnchorURL         string
	Credential        []byte
	AnchorHash        []byte
	ID                uint
	AddedSlot         uint64
	CredentialTag     uint8
	LastActivityEpoch uint64
	ExpiryEpoch       uint64
	Active            bool
	FirstSeenSlot     uint64
	RegistrationEpoch uint64
	// RetirementEpoch is the epoch of a retired DRep's retirement
	// certificate, 0 while it is registered.
	RetirementEpoch uint64
	// Unregistered marks a credential that was delegated to but never
	// registered.
	Unregistered bool
	// LastRegistrationSlot is the added_slot of the most recent
	// registration certificate, 0 when no cert history exists.
	LastRegistrationSlot uint64
	Amount               uint64
}

type DrepPowerAdjustment struct {
	Credential    []byte
	CredentialTag uint8
	Predefined    *uint64
	Amount        uint64
}

type DrepListPageQuery struct {
	CurrentEpoch     uint64
	InactivityPeriod uint64
	InactivityKnown  bool
	Retired          *bool
	Expired          *bool
	Descending       bool
	OrderByAmount    bool
	PowerAdjustments []DrepPowerAdjustment
	Limit            int
	Offset           int
}

type DeregistrationDrep struct {
	DrepCredential []byte
	CertificateID  uint
	ID             uint
	CredentialTag  uint8
	AddedSlot      uint64
	DepositAmount  types.Uint64
}

type RegistrationDrep struct {
	AnchorURL      string
	DrepCredential []byte
	AnchorHash     []byte
	CertificateID  uint
	ID             uint
	CredentialTag  uint8
	AddedSlot      uint64
	DepositAmount  types.Uint64
}

type UpdateDrep struct {
	AnchorURL     string
	Credential    []byte
	AnchorHash    []byte
	CertificateID uint
	ID            uint
	CredentialTag uint8
	AddedSlot     uint64
}

// DrepCertificateAnchor is the anchor a DRep registration or update
// certificate carried; URL is empty when the certificate carried none.
type DrepCertificateAnchor struct {
	URL  string
	Hash []byte
}
