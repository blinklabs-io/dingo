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

package metadata

import (
	"context"
	"sync/atomic"
)

type indexerProfileContextKey struct{}

type indexerProfileRequest struct {
	profile  string
	accepted atomic.Bool
}

// WithIndexerProfile marks a metadata-provider resolution as a partial
// IndexerDB profile. Providers that support profiles must isolate its tables
// from the configured API and consensus stores.
func WithIndexerProfile(ctx context.Context, profile string) context.Context {
	if profile == "" {
		return ctx
	}
	return context.WithValue(
		ctx,
		indexerProfileContextKey{},
		&indexerProfileRequest{
			profile: profile,
		},
	)
}

// IndexerProfile returns the partial IndexerDB profile requested by ctx, or an
// empty string for an ordinary metadata store. Reading a non-empty profile
// acknowledges that the provider implements profile isolation; the caller
// refuses providers that do not acknowledge it.
func IndexerProfile(ctx context.Context) string {
	request, _ := ctx.Value(indexerProfileContextKey{}).(*indexerProfileRequest)
	if request == nil {
		return ""
	}
	request.accepted.Store(true)
	return request.profile
}

// IndexerProfileAccepted reports whether a metadata provider read and
// acknowledged the partial IndexerDB profile carried by ctx.
func IndexerProfileAccepted(ctx context.Context) bool {
	request, _ := ctx.Value(indexerProfileContextKey{}).(*indexerProfileRequest)
	return request != nil && request.accepted.Load()
}
