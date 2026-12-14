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

package blockfrost

import (
	"errors"
	"net/http"
	"strings"
)

// errUpperCaseHex marks a hex path identifier that decodes but is not in
// lower case. The Blockfrost API is case sensitive and encodes hex in lower
// case, so such a value names nothing: the lookup is not found rather than
// malformed.
var errUpperCaseHex = errors.New("hex identifier is not lower case")

// hasUpperCaseHex reports whether a hex string that already decoded holds an
// upper-case digit.
func hasUpperCaseHex(s string) bool {
	return strings.ContainsAny(s, "ABCDEF")
}

func writeComponentNotFound(w http.ResponseWriter) {
	writeError(
		w,
		http.StatusNotFound,
		"Not Found",
		"The requested component has not been found.",
	)
}
