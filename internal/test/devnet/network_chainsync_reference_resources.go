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
	referenceNodePortBase       = 20000
	referenceNodeResourceGroups = 4096
	referenceNodePortsPerGroup  = 4
)

// referenceNodeResourceLease coordinates every node and tracer endpoint used
// by one managed lifecycle. The child processes perform the only network bind;
// keeping this cooperative lease through teardown avoids a close-then-bind
// allocation race between managed trials. Each group also retains both
// published two-port lock names so older and newer controllers serialize the
// same endpoint range.
type referenceNodeResourceLease struct {
	ArtifactDirectory string
	ChainDBServerPort uint16
	ExplorerPort      uint16
	TracerEKGPort     uint16
	TracerPromPort    uint16

	mu     sync.Mutex
	file   *os.File
	pairs  [2]*os.File
	closed bool
}

func acquireReferenceNodeResourceLease(
	artifactDirectory string,
) (*referenceNodeResourceLease, error) {
	canonical, err := canonicalReferenceArtifactDirectory(artifactDirectory)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256([]byte(canonical))
	start := int(binary.BigEndian.Uint32(digest[:4])) % referenceNodeResourceGroups
	return acquireReferenceNodeResourceLeaseFromGroup(canonical, start)
}

func acquireReferenceNodeResourceLeaseFromGroup(
	canonical string,
	start int,
) (*referenceNodeResourceLease, error) {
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
	for attempt := range referenceNodeResourceGroups {
		index := (start + attempt) % referenceNodeResourceGroups
		server := uint16(
			referenceNodePortBase + index*referenceNodePortsPerGroup,
		)
		explorer := server + 1
		ekg := server + 2
		prometheus := server + 3
		paths := []string{
			filepath.Join(
				root,
				fmt.Sprintf(
					"%d-%d-%d-%d.lock",
					server,
					explorer,
					ekg,
					prometheus,
				),
			),
			filepath.Join(root, fmt.Sprintf("%d-%d.lock", server, explorer)),
			filepath.Join(root, fmt.Sprintf("%d-%d.lock", ekg, prometheus)),
		}
		files := make([]*os.File, 0, len(paths))
		available := true
		for _, path := range paths {
			file, acquired, lockErr := acquireReferenceNodeResourceLock(path)
			if lockErr != nil {
				return nil, errors.Join(
					lockErr,
					releaseReferenceNodeResourceLocks(files...),
				)
			}
			if !acquired {
				available = false
				if cleanupErr := releaseReferenceNodeResourceLocks(files...); cleanupErr != nil {
					return nil, cleanupErr
				}
				break
			}
			files = append(files, file)
		}
		if !available {
			continue
		}
		return &referenceNodeResourceLease{
			ArtifactDirectory: canonical,
			ChainDBServerPort: server,
			ExplorerPort:      explorer,
			TracerEKGPort:     ekg,
			TracerPromPort:    prometheus,
			file:              files[0],
			pairs:             [2]*os.File{files[1], files[2]},
		}, nil
	}
	return nil, errors.New("reference node port leases are exhausted")
}

func acquireReferenceNodeResourceLock(path string) (*os.File, bool, error) {
	fd, err := unix.Open(
		path,
		unix.O_CLOEXEC|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_RDWR,
		0o600,
	)
	if err != nil {
		return nil, false, err
	}
	file := os.NewFile(uintptr(fd), path)
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		closeErr := file.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, false, closeErr
		}
		return nil, false, errors.Join(err, closeErr)
	}
	return file, true, nil
}

func releaseReferenceNodeResourceLocks(files ...*os.File) error {
	var result error
	for _, file := range files {
		if file == nil {
			continue
		}
		result = errors.Join(
			result,
			unix.Flock(int(file.Fd()), unix.LOCK_UN),
			file.Close(),
		)
	}
	return result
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
	canonical, err := canonicalReferenceArtifactDirectory(artifactDirectory)
	if err != nil {
		return err
	}
	if l.closed || l.file == nil || l.pairs[0] == nil || l.pairs[1] == nil ||
		l.ArtifactDirectory != canonical ||
		l.ChainDBServerPort != serverPort || l.ExplorerPort != explorerPort ||
		serverPort == 0 || explorerPort == 0 || l.TracerEKGPort == 0 ||
		l.TracerPromPort == 0 ||
		len(map[uint16]bool{
			serverPort: serverPort > 0, explorerPort: explorerPort > 0,
			l.TracerEKGPort:  l.TracerEKGPort > 0,
			l.TracerPromPort: l.TracerPromPort > 0,
		}) != referenceNodePortsPerGroup {
		return errors.New("reference node resource lease differs from the lifecycle")
	}
	return nil
}

func canonicalReferenceArtifactDirectory(path string) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return "", errors.New(
			"reference artifact directory is not an absolute canonical path",
		)
	}
	resolved, err := normalizeChainSyncStatePath(path)
	if err != nil {
		return "", fmt.Errorf(
			"resolving reference artifact directory ancestors: %w",
			err,
		)
	}
	if resolved != path {
		return "", errors.New(
			"reference artifact directory has a symlink-substituted ancestor",
		)
	}
	return path, nil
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
	if l.file == nil || l.pairs[0] == nil || l.pairs[1] == nil {
		return errors.New("reference node resource lease file is unavailable")
	}
	return releaseReferenceNodeResourceLocks(
		l.file,
		l.pairs[0],
		l.pairs[1],
	)
}
