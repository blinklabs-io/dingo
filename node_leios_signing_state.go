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

package dingo

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/blinklabs-io/dingo/internal/fsyncdir"
	"github.com/blinklabs-io/dingo/ledger/leios"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

type unavailableLeiosSigningState struct{}

func (unavailableLeiosSigningState) Reserve(
	_ []byte, _ uint64, _ lcommon.Blake2b256,
) error {
	return errors.New(
		"local leios signing requires persistent storage and genesis identity",
	)
}

func (n *Node) newLeiosSigningState() (leios.LocalVoteSafetyStore, error) {
	if n.config.dataDir == "" || n.config.cardanoNodeConfig == nil ||
		n.config.cardanoNodeConfig.ShelleyGenesisHash == "" {
		return unavailableLeiosSigningState{}, nil
	}
	cfg := n.config.cardanoNodeConfig
	identity, err := json.Marshal([]any{
		n.config.networkMagic,
		strings.ToLower(cfg.ByronGenesisHash),
		strings.ToLower(cfg.ShelleyGenesisHash),
		strings.ToLower(cfg.AlonzoGenesisHash),
		strings.ToLower(cfg.ConwayGenesisHash),
		strings.ToLower(cfg.DijkstraGenesisHash),
	})
	if err != nil {
		return nil, err
	}
	return leios.NewFileLocalVoteSafety(
		filepath.Join(n.config.dataDir, leiosSigningStateDir), identity,
	)
}

const leiosSigningStateDir = "leios-signing-state"

// The caller has stopped voting before this copy. Chain snapshots must not
// replace a node's operational signing history, including on restore rollback.
func preserveLeiosSigningState(dataDir, stagingDir string) error {
	src := filepath.Join(dataDir, leiosSigningStateDir)
	dst := filepath.Join(stagingDir, leiosSigningStateDir)
	entries, err := os.ReadDir(src)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// A snapshot may carry the source node's signing state. It is not this
	// node's history, even when the snapshot is older than the current tip.
	if err := os.RemoveAll(dst); err != nil {
		return err
	}
	if errors.Is(err, os.ErrNotExist) {
		return fsyncdir.Sync(stagingDir)
	}
	if err := os.Mkdir(dst, 0o700); err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			return fmt.Errorf("unexpected signing state entry %q", entry.Name())
		}
		in, err := os.Open(filepath.Join(src, entry.Name()))
		if err != nil {
			return err
		}
		out, err := os.OpenFile(
			filepath.Join(dst, entry.Name()),
			os.O_CREATE|os.O_EXCL|os.O_WRONLY,
			0o600,
		)
		if err != nil {
			_ = in.Close()
			return err
		}
		_, copyErr := io.Copy(out, in)
		inErr := in.Close()
		syncErr := out.Sync()
		closeErr := out.Close()
		if err := errors.Join(copyErr, inErr, syncErr, closeErr); err != nil {
			return err
		}
	}
	if err := fsyncdir.SyncStrict(dst); err != nil {
		return err
	}
	return fsyncdir.SyncStrict(stagingDir)
}

// A live restore can replace the directory entry that owns signing state.
// Its parent must receive the same strict durability guarantee as each vote.
func syncRestoreDataParent(parent string, dataDirs ...string) error {
	present, err := hasLeiosSigningState(dataDirs...)
	if err != nil {
		return err
	}
	if present {
		return fsyncdir.SyncStrict(parent)
	}
	return fsyncdir.Sync(parent)
}

func hasLeiosSigningState(dataDirs ...string) (bool, error) {
	for _, dir := range dataDirs {
		_, err := os.Stat(filepath.Join(dir, leiosSigningStateDir))
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	return false, nil
}
