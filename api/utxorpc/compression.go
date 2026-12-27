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

package utxorpc

import (
	"compress/zlib"
	"io"

	"connectrpc.com/connect"
)

// compressionDeflate is the gRPC "deflate" message encoding. gRPC defines it
// as the zlib format (RFC 1950), not raw DEFLATE, and C-core clients such as
// grpcio send it that way.
const compressionDeflate = "deflate"

// withDeflateCompression registers the gRPC "deflate" encoding alongside
// connect-go's built-in gzip. Without it a deflate request is answered with
// an empty grpc-encoding header, which C-core clients cannot parse, so they
// never see the status.
func withDeflateCompression() connect.HandlerOption {
	return connect.WithCompression(
		compressionDeflate,
		newZlibDecompressor,
		newZlibCompressor,
	)
}

func newZlibDecompressor() connect.Decompressor {
	return &zlibDecompressor{}
}

func newZlibCompressor() connect.Compressor {
	// connect-go Resets the writer onto each message's buffer before use.
	return zlib.NewWriter(io.Discard)
}

// zlibDecompressor adapts the zlib reader to connect.Decompressor, which
// connect-go pools and Resets per message. A zlib reader cannot be built
// before its stream header is readable, so the first Reset creates it and
// later Resets reuse it.
type zlibDecompressor struct {
	reader io.ReadCloser
}

func (d *zlibDecompressor) Read(p []byte) (int, error) {
	if d.reader == nil {
		return 0, io.EOF
	}
	return d.reader.Read(p)
}

func (d *zlibDecompressor) Reset(r io.Reader) error {
	if resetter, ok := d.reader.(zlib.Resetter); ok {
		return resetter.Reset(r, nil)
	}
	reader, err := zlib.NewReader(r)
	if err != nil {
		return err
	}
	d.reader = reader
	return nil
}

func (d *zlibDecompressor) Close() error {
	if d.reader == nil {
		return nil
	}
	return d.reader.Close()
}
