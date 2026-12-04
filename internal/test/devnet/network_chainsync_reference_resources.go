//go:build linux && devnet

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

package devnet

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	referenceNodePortBase  = 20000
	referenceNodePortPairs = 4096
)

// referenceNodeResourceLease coordinates the port pair used by one managed
// lifecycle. The child processes perform the only network bind; keeping this
// cooperative lease through teardown avoids a close-then-bind allocation race.
type referenceNodeResourceLease struct {
	ArtifactDirectory string
	ChainDBServerPort uint16
	ExplorerPort      uint16

	mu     sync.Mutex
	file   *os.File
	closed bool
}

func acquireReferenceNodeResourceLease(
	artifactDirectory string,
) (*referenceNodeResourceLease, error) {
	if !filepath.IsAbs(artifactDirectory) {
		return nil, errors.New("reference node resources require an absolute artifact directory")
	}
	root := filepath.Join(
		os.TempDir(),
		fmt.Sprintf("dingo-reference-node-ports-%d", os.Getuid()),
	)
	if err := os.Mkdir(root, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(root)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() ||
		info.Mode().Perm() != 0o700 {
		return nil, errors.Join(
			errors.New("reference node resource lease directory is unsafe"),
			err,
		)
	}
	digest := sha256.Sum256([]byte(filepath.Clean(artifactDirectory)))
	start := int(binary.BigEndian.Uint32(digest[:4])) % referenceNodePortPairs
	for attempt := range referenceNodePortPairs {
		index := (start + attempt) % referenceNodePortPairs
		server := uint16(referenceNodePortBase + index*2)
		explorer := server + 1
		path := filepath.Join(root, fmt.Sprintf("%d-%d.lock", server, explorer))
		fd, openErr := unix.Open(
			path,
			unix.O_CLOEXEC|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_RDWR,
			0o600,
		)
		if openErr != nil {
			return nil, openErr
		}
		file := os.NewFile(uintptr(fd), path)
		if lockErr := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); lockErr != nil {
			closeErr := file.Close()
			if errors.Is(lockErr, unix.EWOULDBLOCK) {
				if closeErr != nil {
					return nil, closeErr
				}
				continue
			}
			return nil, errors.Join(lockErr, closeErr)
		}
		return &referenceNodeResourceLease{
			ArtifactDirectory: filepath.Clean(artifactDirectory),
			ChainDBServerPort: server,
			ExplorerPort:      explorer,
			file:              file,
		}, nil
	}
	return nil, errors.New("reference node port leases are exhausted")
}

func (l *referenceNodeResourceLease) Validate(
	artifactDirectory string,
	serverPort uint16,
	explorerPort uint16,
) error {
	if l == nil {
		return errors.New("reference node resources lack a lease")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.file == nil ||
		l.ArtifactDirectory != filepath.Clean(artifactDirectory) ||
		l.ChainDBServerPort != serverPort || l.ExplorerPort != explorerPort ||
		serverPort == 0 || explorerPort == 0 || serverPort == explorerPort {
		return errors.New("reference node resource lease differs from the lifecycle")
	}
	return nil
}

func (l *referenceNodeResourceLease) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	if l.file == nil {
		return errors.New("reference node resource lease file is unavailable")
	}
	err := unix.Flock(int(l.file.Fd()), unix.LOCK_UN)
	return errors.Join(err, l.file.Close())
}
