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

// Package startgate implements the private controller/child handshake used to
// stop an attested child before it reads configuration, state, or networking.
package startgate

import (
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
)

const (
	// ArgumentName is registered only by subprocess test fixtures. Dingo removes
	// the private argument before constructing its public command tree.
	ArgumentName = "controller-start-gate"
	argument     = "--" + ArgumentName
	readyFD      = 3
	releaseFD    = 4
	nonceBytes   = 32
)

type identity struct {
	nonce   string
	ready   []byte
	release []byte
}

func newIdentity(nonce string) (identity, error) {
	decoded, err := hex.DecodeString(nonce)
	if err != nil || len(decoded) != nonceBytes ||
		hex.EncodeToString(decoded) != nonce {
		return identity{}, errors.New("invalid controller start-gate identity")
	}
	return identity{
		nonce:   nonce,
		ready:   []byte("DINGO-START-GATE-READY:" + nonce + "\n"),
		release: []byte("DINGO-START-GATE-RELEASE:" + nonce + "\n"),
	}, nil
}

func parseValue(value string) (identity, error) {
	parts := strings.Split(value, ",")
	if len(parts) != 3 || parts[0] != strconv.Itoa(readyFD) ||
		parts[1] != strconv.Itoa(releaseFD) {
		return identity{}, errors.New(
			"invalid controller start-gate descriptors",
		)
	}
	return newIdentity(parts[2])
}

// IsArgument reports whether arg attempts to name the private gate argument.
func IsArgument(arg string) bool {
	return arg == argument || strings.HasPrefix(arg, argument+"=")
}

// Await removes and, when present, waits on one exact private gate argument.
func Await(args []string) ([]string, error) {
	filtered := make([]string, 0, len(args))
	value := ""
	for _, arg := range args {
		if !IsArgument(arg) {
			filtered = append(filtered, arg)
			continue
		}
		if value != "" || arg == argument {
			return nil, errors.New("invalid controller start-gate declaration")
		}
		value = strings.TrimPrefix(arg, argument+"=")
		if value == "" {
			return nil, errors.New("invalid controller start-gate declaration")
		}
	}
	if err := AwaitValue(value); err != nil {
		return nil, err
	}
	return filtered, nil
}
