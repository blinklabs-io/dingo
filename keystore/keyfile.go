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

// Package keystore opens and reads Cardano key files with platform-specific
// file and permission checks.
package keystore

import (
	"errors"
	"fmt"
	"io"
	"os"
)

// Errors returned when a file fails the platform's key file checks.
var (
	ErrInsecureFileMode  = errors.New("insecure file mode")
	ErrInsecureFileOwner = errors.New("insecure file owner")
	ErrNotRegularFile    = errors.New("key path is not a regular file")
)

// Cardano key envelopes are small JSON objects containing fixed-size key
// material. One MiB leaves ample room for formatting while bounding reads.
const maxKeyFileSize = 1 << 20

// CheckOpenFilePermissions verifies that an already-opened key file is
// not accessible beyond its owner, returning ErrInsecureFileMode
// otherwise. On Unix this checks the file mode via fstat on the open
// handle (avoiding a TOCTOU race between check and read); on Windows it
// inspects the file's DACL for well-known insecure groups. Exported for
// other packages that load their own key material (e.g. Leios vote
// signing keys).
func CheckOpenFilePermissions(f *os.File) error {
	return checkOpenFilePermissions(f)
}

// CheckOpenFileOwnerAndPermissions verifies that an already-opened secret file
// is controlled by the current user and is not accessible by other users where
// the platform exposes those properties.
func CheckOpenFileOwnerAndPermissions(f *os.File) error {
	if err := CheckOpenFilePermissions(f); err != nil {
		return err
	}
	return checkOpenFileOwner(f)
}

// OpenRegularFile opens path and verifies from the returned handle that it is
// a regular file. On Unix the open itself is nonblocking, so a FIFO cannot
// stall key loading before its type is checked. Symlinks to regular files are
// accepted, and the caller reads from the same handle that was validated.
func OpenRegularFile(path string) (*os.File, error) {
	f, err := openFileForValidation(path)
	if err != nil {
		return nil, err
	}
	return validateRegularFile(f, path)
}

// OpenRegularFileNoFollow opens path without following a symlink in its final
// component and verifies from the returned handle that it is a regular file.
func OpenRegularFileNoFollow(path string) (*os.File, error) {
	f, err := openFileNoFollow(path)
	if err != nil {
		return nil, err
	}
	return validateRegularFile(f, path)
}

func validateRegularFile(f *os.File, path string) (*os.File, error) {
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("failed to stat key file %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf(
			"key file %q is not a regular file (mode %s): %w",
			path, info.Mode(), ErrNotRegularFile,
		)
	}
	return f, nil
}

// ReadRegularKeyFile reads a bounded Cardano key envelope from a regular file.
func ReadRegularKeyFile(path string) ([]byte, error) {
	f, err := OpenRegularFile(path)
	if err != nil {
		return nil, err
	}
	defer f.Close() //nolint:errcheck // read-only handle
	return readBoundedKeyFile(f, path)
}

func readBoundedKeyFile(f *os.File, path string) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(f, maxKeyFileSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxKeyFileSize {
		return nil, fmt.Errorf(
			"key file %q exceeds maximum size of %d bytes",
			path, maxKeyFileSize,
		)
	}
	return data, nil
}

// ReadSecretKeyFile reads a bounded Cardano key envelope from a regular file
// after verifying that the file is accessible only to its owner.
func ReadSecretKeyFile(path string) ([]byte, error) {
	f, err := OpenRegularFile(path)
	if err != nil {
		return nil, err
	}
	defer f.Close() //nolint:errcheck // read-only handle
	if err := CheckOpenFilePermissions(f); err != nil {
		return nil, err
	}
	return readBoundedKeyFile(f, path)
}
