//go:build linux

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

package experiment

import (
	"errors"
	"net"
	"sync"
	"syscall"
)

// SamplingDisruptions identifies managed operations that may remove endpoints.
// It permits recording typed endpoint absence, never malformed responses,
// ownership failures or read timeouts. The completed-trial reader independently
// requires the named action to succeed before accepting an unavailable value.
type SamplingDisruptions struct {
	mu     sync.Mutex
	active map[string]string
}

// Begin starts one operation for a managed node. The returned closure ends it.
func (d *SamplingDisruptions) Begin(node, action string) (func(), error) {
	if d == nil {
		return func() {}, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if node == "" || action == "" || d.active[node] != "" {
		return nil, errors.New("invalid or overlapping sampling disruption")
	}
	if d.active == nil {
		d.active = make(map[string]string)
	}
	d.active[node] = action
	var once sync.Once
	return func() { once.Do(func() { d.mu.Lock(); defer d.mu.Unlock(); delete(d.active, node) }) }, nil
}

func absentEndpoint(err error, endpoint string) bool {
	if err == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !absentEndpoint(child, endpoint) {
				return false
			}
		}
		return true
	}
	var operation *net.OpError
	if !errors.As(err, &operation) || operation.Op != "dial" ||
		operation.Addr == nil || operation.Addr.String() != endpoint {
		return false
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if _, ok := errors.AsType[*net.OpError](wrapped.Unwrap()); ok {
			return absentEndpoint(wrapped.Unwrap(), endpoint)
		}
	}
	return absentEndpointCause(operation.Err)
}

func (d *SamplingDisruptions) unavailable(
	p *Process,
	endpoint string,
	err error,
) string {
	if d == nil || !absentEndpoint(err, endpoint) {
		return ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	action := d.active[p.Spec.Name]
	if action == "" || p.Alive() != nil {
		return ""
	}
	return action
}

func samplingDisruption(
	options []*SamplingDisruptions,
) (*SamplingDisruptions, error) {
	if len(options) > 1 {
		return nil, errors.New("multiple sampling disruption owners")
	}
	if len(options) == 0 {
		return nil, nil
	}
	return options[0], nil
}

func absentEndpointCause(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !absentEndpointCause(child) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return absentEndpointCause(wrapped.Unwrap())
	}
	return errors.Is(err, syscall.ENOENT) ||
		errors.Is(err, syscall.ECONNREFUSED)
}
