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

package stakeproof

import (
	"bufio"
	"bytes"
	"errors"
	"io"

	"github.com/klauspost/compress/zstd"
)

// Only the transport prefix differs. Checkpoint authentication still uses
// the original v1 domain, regardless of how the headers arrived.
const detachedDomain = "dingo/mainnet/stake/h1"

// Encoding selects optional transport features. A non-nil Headers receives
// the exact length-prefixed header CBOR in chain order, including the
// boundary header. Zstd compresses each stream independently.
type Encoding struct {
	Zstd    bool
	Headers io.Writer
}

// WriteProof generates a reusable artifact. Discard both outputs on error.
// Each encoder uses a single worker to bound the extra memory on a relay.
func (p *Prover) WriteProof(
	blocks io.ReadSeeker,
	end Hash,
	w io.Writer,
	enc Encoding,
) (d Distribution, err error) {
	output, err := enc.writer(w)
	if err != nil {
		return Distribution{}, err
	}
	defer func() { err = errors.Join(err, output.Close()) }()
	var headers io.Writer
	if enc.Headers != nil {
		h, e := enc.writer(enc.Headers)
		if e != nil {
			return Distribution{}, e
		}
		defer func() { err = errors.Join(err, h.Close()) }()
		headers = h
	}
	return p.generate(blocks, end, output, headers)
}

func (enc Encoding) writer(dst io.Writer) (io.WriteCloser, error) {
	if !enc.Zstd {
		return &bufferedOutput{bufio.NewWriter(dst)}, nil
	}
	return zstd.NewWriter(dst, zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderLevel(zstd.SpeedBetterCompression),
		zstd.WithWindowSize(4<<20), zstd.WithLowerEncoderMem(true))
}

type bufferedOutput struct{ *bufio.Writer }

func (w *bufferedOutput) Close() error { return w.Flush() }

// VerifyWithHeaders verifies a proof with a separate, untrusted stream of
// framed headers. Pass nil for an ordinary proof. Both streams accept plain
// or Zstandard data. The checkpoint and endpoint must be authenticated.
func VerifyWithHeaders(
	proof, headers io.Reader,
	trusted, end Hash,
) (Distribution, error) {
	r, closeProof, err := openStream(proof)
	if err != nil {
		return Distribution{}, err
	}
	defer closeProof()
	var h *bufio.Reader
	if headers != nil {
		var closeHeaders func()
		h, closeHeaders, err = openStream(headers)
		if err != nil {
			return Distribution{}, err
		}
		defer closeHeaders()
	}
	return verify(r, h, trusted, end)
}

func openStream(src io.Reader) (*bufio.Reader, func(), error) {
	r := bufio.NewReader(src)
	prefix, err := r.Peek(4)
	if err != nil {
		return nil, nil, err
	}
	if !bytes.Equal(prefix, []byte{0x28, 0xb5, 0x2f, 0xfd}) {
		return r, func() {}, nil
	}
	dec, err := zstd.NewReader(
		r,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(8<<20),
	)
	if err != nil {
		return nil, nil, err
	}
	return bufio.NewReader(dec), dec.Close, nil
}
