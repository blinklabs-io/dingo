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
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/protobuf/proto"
)

// grpcFrame wraps a protobuf message in the gRPC length-prefixed framing,
// flagged as compressed when compressed is true.
func grpcFrame(payload []byte, compressed bool) []byte {
	frame := make([]byte, 5, 5+len(payload))
	if compressed {
		frame[0] = 1
	}
	binary.BigEndian.PutUint32(frame[1:], uint32(len(payload)))
	return append(frame, payload...)
}

// TestGRPCRequestCompression sends a raw gRPC request in each encoding a
// gRPC C-core client may use. "deflate" in gRPC is the zlib format
// (RFC 1950), which is what C-core and grpcio send.
func TestGRPCRequestCompression(t *testing.T) {
	t.Parallel()

	srv, httpClient := newReflectionTestServer(t)
	msg, err := proto.Marshal(&healthv1.HealthCheckRequest{
		Service: "utxorpc.v1alpha.query.QueryService",
	})
	require.NoError(t, err)

	compress := map[string]func(io.Writer) io.WriteCloser{
		"gzip": func(w io.Writer) io.WriteCloser { return gzip.NewWriter(w) },
		"deflate": func(w io.Writer) io.WriteCloser {
			return zlib.NewWriter(w)
		},
	}
	for _, encoding := range []string{"identity", "gzip", "deflate"} {
		t.Run(encoding, func(t *testing.T) {
			t.Parallel()
			payload := msg
			if newWriter, ok := compress[encoding]; ok {
				var buf bytes.Buffer
				w := newWriter(&buf)
				_, err := w.Write(msg)
				require.NoError(t, err)
				require.NoError(t, w.Close())
				payload = buf.Bytes()
			}
			req, err := http.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				srv.URL+"/grpc.health.v1.Health/Check",
				bytes.NewReader(grpcFrame(payload, encoding != "identity")),
			)
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/grpc")
			req.Header.Set("Te", "trailers")
			req.Header.Set("Grpc-Encoding", encoding)
			req.Header.Set("Grpc-Accept-Encoding", "identity,deflate,gzip")
			resp, err := httpClient.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(
				t, "0", resp.Trailer.Get("Grpc-Status"),
				"grpc-message: %s", resp.Trailer.Get("Grpc-Message"),
			)
			require.GreaterOrEqual(t, len(body), 5)
			var res healthv1.HealthCheckResponse
			require.NoError(t, proto.Unmarshal(body[5:], &res))
			require.Equal(
				t, healthv1.HealthCheckResponse_SERVING, res.GetStatus(),
			)
			for _, want := range []string{"gzip", "deflate"} {
				require.Contains(
					t,
					strings.Split(
						resp.Header.Get("Grpc-Accept-Encoding"), ",",
					),
					want,
				)
			}
		})
	}
}

// TestGRPCDeflateResponse round-trips a response large enough to be
// compressed: a client that sends and accepts only deflate must get a
// deflate-encoded response it can decode as zlib.
func TestGRPCDeflateResponse(t *testing.T) {
	t.Parallel()

	srv, httpClient := newReflectionTestServer(t)
	client := connect.NewClient[
		reflectionv1.ServerReflectionRequest,
		reflectionv1.ServerReflectionResponse,
	](
		httpClient,
		srv.URL+
			"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		connect.WithGRPC(),
		connect.WithAcceptCompression(
			compressionDeflate, newZlibDecompressor, newZlibCompressor,
		),
		connect.WithSendCompression(compressionDeflate),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	stream := client.CallBidiStream(ctx)
	require.NoError(t, stream.Send(&reflectionv1.ServerReflectionRequest{
		MessageRequest: &reflectionv1.ServerReflectionRequest_FileContainingSymbol{
			FileContainingSymbol: "utxorpc.v1alpha.query.QueryService",
		},
	}))
	require.NoError(t, stream.CloseRequest())
	res, err := stream.Receive()
	require.NoError(t, err)
	require.NoError(t, stream.CloseResponse())
	require.Equal(
		t, compressionDeflate, stream.ResponseHeader().Get("Grpc-Encoding"),
	)
	require.NotEmpty(
		t, res.GetFileDescriptorResponse().GetFileDescriptorProto(),
	)
}
