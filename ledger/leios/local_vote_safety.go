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

package leios

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/blinklabs-io/dingo/internal/fsyncdir"
	"github.com/blinklabs-io/dingo/keystore"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"golang.org/x/sync/errgroup"
)

// ErrLocalVoteConflict refuses a signing decision at or below a credential's
// durable election floor unless it repeats the identical signed message.
var ErrLocalVoteConflict = errors.New(
	"local leios vote conflicts with signing history",
)

var errLocalVoteBatchUnsupported = errors.New(
	"local leios signing state cannot reserve several seats at once",
)

// LocalVoteSafetyStore reserves a decision durably before a signature can
// escape. Repeating the same message is safe; rollback must never undo it.
// A plan holding more than one local seat signs only through a store that
// also provides ReserveBatch([][]byte, uint64, lcommon.Blake2b256) error.
type LocalVoteSafetyStore interface {
	Reserve(publicKey []byte, slot uint64, rbHash lcommon.Blake2b256) error
}

// FileLocalVoteSafety stores one fixed-size latest election per network and
// BLS credential. It is not ledger data and must survive chain restoration.
// Independent instances use nonblocking operating-system file locks;
// contention fails closed rather than waiting for another writer.
type FileLocalVoteSafety struct {
	dir           string
	network       []byte
	syncDirectory func(string) error
}

// NewFileLocalVoteSafety scopes decisions to an immutable network identity,
// such as the canonical genesis hashes, rather than a reusable network name.
func NewFileLocalVoteSafety(
	dir string,
	network []byte,
) (*FileLocalVoteSafety, error) {
	if dir == "" || len(network) == 0 {
		return nil, errors.New(
			"local leios signing state needs a path and network identity",
		)
	}
	return &FileLocalVoteSafety{
		dir:           dir,
		network:       bytes.Clone(network),
		syncDirectory: fsyncdir.SyncStrict,
	}, nil
}

const localVoteStateSize = 4 + sha256.Size + 8 + 32 + sha256.Size

// Reserve persists even an identical retry: a previous directory sync may
// have failed after rename, leaving readable but not yet durable state.
func (s *FileLocalVoteSafety) Reserve(
	publicKey []byte, slot uint64, rbHash lcommon.Blake2b256,
) error {
	return s.ReserveBatch([][]byte{publicKey}, slot, rbHash)
}

// ReserveBatch confirms every selected credential before any is signed.
// File syncs run with bounded concurrency and share one directory sync; a
// partial failure conservatively reserves some decisions but permits no vote.
func (s *FileLocalVoteSafety) ReserveBatch(
	publicKeys [][]byte, slot uint64, rbHash lcommon.Blake2b256,
) (retErr error) {
	identities := make(map[string][sha256.Size]byte, len(publicKeys))
	for _, key := range publicKeys {
		if len(key) != VotePublicKeySize &&
			!pqcrypto.IsSignaturePublicKeyObject(key) {
			return errors.New("invalid local leios voting public key length")
		}
		identity := sha256.Sum256(append(bytes.Clone(s.network), key...))
		identities[hex.EncodeToString(identity[:])] = identity
	}
	if len(identities) == 0 {
		return nil
	}
	if err := os.Mkdir(s.dir, 0o700); err != nil &&
		!errors.Is(err, os.ErrExist) {
		return err
	}
	if err := s.syncDirectory(filepath.Dir(s.dir)); err != nil {
		return err
	}
	names := make([]string, 0, len(identities))
	for name := range identities {
		names = append(names, name)
	}
	// Overlapping batches acquire credentials in the same order. The locks
	// remain held through directory durability and are released on every exit.
	slices.Sort(names)
	locks := make([]*os.File, 0, len(names))
	defer func() {
		for _, lock := range locks {
			retErr = errors.Join(retErr, lock.Close())
		}
	}()
	data := make([][]byte, len(names))
	for i, name := range names {
		lock, err := os.OpenFile(
			filepath.Join(s.dir, name+".lock"),
			os.O_CREATE|os.O_RDWR,
			0o600,
		)
		if err != nil {
			return err
		}
		locks = append(locks, lock)
		if err := lockLocalVoteFile(lock); err != nil {
			return fmt.Errorf("lock local leios signing state: %w", err)
		}
		data[i], err = prepareLocalVoteState(
			filepath.Join(s.dir, name+".state"),
			identities[name],
			slot,
			rbHash,
		)
		if err != nil {
			return err
		}
	}
	var writes errgroup.Group
	writes.SetLimit(4)
	for i, name := range names {
		writes.Go(
			func() error {
				return writeLocalVoteState(
					filepath.Join(s.dir, name+".state"), data[i],
				)
			},
		)
	}
	if err := writes.Wait(); err != nil {
		return err
	}
	return s.syncDirectory(s.dir)
}

func prepareLocalVoteState(
	path string,
	identity [sha256.Size]byte,
	slot uint64,
	rbHash lcommon.Blake2b256,
) ([]byte, error) {
	prev, err := readLocalVoteState(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err == nil {
		if !bytes.Equal(prev[4:36], identity[:]) {
			return nil, errors.New("local leios signing identity mismatch")
		}
		lastSlot := binary.BigEndian.Uint64(prev[36:44])
		if slot < lastSlot ||
			(slot == lastSlot && !bytes.Equal(prev[44:76], rbHash[:])) {
			return nil, ErrLocalVoteConflict
		}
	}
	data := make([]byte, localVoteStateSize)
	copy(data, "LV01")
	copy(data[4:36], identity[:])
	binary.BigEndian.PutUint64(data[36:44], slot)
	copy(data[44:76], rbHash[:])
	checksum := sha256.Sum256(data[:76])
	copy(data[76:], checksum[:])
	return data, nil
}

// readLocalVoteState refuses a symlink rather than following it: a dangling
// link would otherwise read as absent state and reset the credential's floor.
// The open is nonblocking, so a FIFO is rejected instead of stalling Stop.
func readLocalVoteState(path string) ([]byte, error) {
	f, err := keystore.OpenRegularFileNoFollow(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, localVoteStateSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) != localVoteStateSize || string(data[:4]) != "LV01" {
		return nil, errors.New("invalid local leios signing state")
	}
	checksum := sha256.Sum256(data[:76])
	if !bytes.Equal(data[76:], checksum[:]) {
		return nil, errors.New("corrupt local leios signing state")
	}
	return data, nil
}

func writeLocalVoteState(
	path string,
	data []byte,
) error {
	f, err := os.OpenFile(
		path+".tmp",
		os.O_CREATE|os.O_TRUNC|os.O_WRONLY,
		0o600,
	)
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return nil
}
