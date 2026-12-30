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

package pluginstore

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"path"
)

const (
	maxBinaryBytes   = 1 << 30
	maxManifestBytes = 1 << 20
)

// layerFiles are the two files a plugin layer holds.
type layerFiles struct {
	binary   []byte
	manifest []byte
}

// readLayer unpacks a plugin layer in memory. The layer must hold exactly the
// plugin executable and manifest.json as regular files; any other entry, a
// duplicate, or an oversized file refuses the layer, so nothing outside the
// two expected files can reach the install directory.
func readLayer(r io.Reader, name string) (layerFiles, error) {
	zr, err := gzip.NewReader(r)
	if err != nil {
		return layerFiles{}, fmt.Errorf("open plugin layer: %w", err)
	}
	defer zr.Close()
	var out layerFiles
	var haveBinary, haveManifest bool
	tr := tar.NewReader(zr)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return layerFiles{}, fmt.Errorf("read plugin layer: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg {
			return layerFiles{}, fmt.Errorf(
				"plugin layer entry %q is not a regular file", hdr.Name,
			)
		}
		switch path.Clean(hdr.Name) {
		case BinaryName(name):
			if haveBinary {
				return layerFiles{}, errors.New("plugin layer repeats the executable")
			}
			out.binary, err = readCapped(tr, hdr.Size, maxBinaryBytes)
			haveBinary = true
		case "manifest.json":
			if haveManifest {
				return layerFiles{}, errors.New("plugin layer repeats manifest.json")
			}
			out.manifest, err = readCapped(tr, hdr.Size, maxManifestBytes)
			haveManifest = true
		default:
			return layerFiles{}, fmt.Errorf(
				"plugin layer holds unexpected entry %q", hdr.Name,
			)
		}
		if err != nil {
			return layerFiles{}, err
		}
	}
	if !haveBinary || !haveManifest {
		return layerFiles{}, fmt.Errorf(
			"plugin layer must hold %s and manifest.json", BinaryName(name),
		)
	}
	return out, nil
}

func readCapped(r io.Reader, size, limit int64) ([]byte, error) {
	if size < 0 || size > limit {
		return nil, fmt.Errorf("plugin layer file of %d bytes exceeds %d", size, limit)
	}
	data, err := io.ReadAll(io.LimitReader(r, size))
	if err != nil {
		return nil, fmt.Errorf("read plugin layer file: %w", err)
	}
	if int64(len(data)) != size {
		return nil, errors.New("plugin layer file is truncated")
	}
	return data, nil
}
