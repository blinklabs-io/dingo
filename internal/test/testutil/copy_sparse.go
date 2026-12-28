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

package testutil

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// sparseCopyBlock is the unit CopyDirSparse reads, and the granularity at
// which it leaves zeros unwritten.
const sparseCopyBlock = 1 << 20

// CopyDirSparse copies the directory tree at src to dst the way os.CopyFS
// does, with the same modes and refusing to overwrite, except that every
// all-zero block of a regular file is skipped rather than written. The copy
// reads back byte for byte the same as the source.
//
// os.CopyFS writes a file's holes out as data. A badger value log is a
// sparse file as large as twice its configured size, so a copy of a node's
// data directory allocates and dirties gigabytes the source never held, and
// badger syncs all of it when it opens the copy. A crash leaves the holes
// where they are; this copy does too.
func CopyDirSparse(dst, src string) error {
	return filepath.WalkDir(
		src,
		func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(src, path)
			if err != nil {
				return err
			}
			target := filepath.Join(dst, rel)
			switch {
			case d.IsDir():
				return os.MkdirAll(target, 0o777)
			case d.Type().IsRegular():
				info, err := d.Info()
				if err != nil {
					return err
				}
				return copyFileSparse(
					target, path, 0o666|info.Mode().Perm()&0o111,
				)
			default:
				return fmt.Errorf(
					"copy %s: %w: not a regular file or directory",
					path, fs.ErrInvalid,
				)
			}
		},
	)
}

func copyFileSparse(dst, src string, perm fs.FileMode) (err error) {
	in, err := os.Open(src) //nolint:gosec // a test copies its own tree
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile( //nolint:gosec // a test copies its own tree
		dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm,
	)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, out.Close())
	}()
	buf := make([]byte, sparseCopyBlock)
	zeros := make([]byte, sparseCopyBlock)
	var size int64
	for {
		n, readErr := io.ReadFull(in, buf)
		if n > 0 {
			if bytes.Equal(buf[:n], zeros[:n]) {
				if _, err := out.Seek(int64(n), io.SeekCurrent); err != nil {
					return err
				}
			} else if _, err := out.Write(buf[:n]); err != nil {
				return err
			}
			size += int64(n)
		}
		if errors.Is(readErr, io.EOF) ||
			errors.Is(readErr, io.ErrUnexpectedEOF) {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	// Seeking past a trailing hole does not extend the file, so set the
	// length explicitly.
	return out.Truncate(size)
}
