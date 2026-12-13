//go:build dingo_extra_plugins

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

package postgres

import (
	"errors"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// dsnPlaceholder stands in for the connection string in a parse error.
const dsnPlaceholder = "***redacted***"

// redactedDSNError carries a DSN parse error with a message that no longer
// quotes the connection string. errors.As still reaches the original.
type redactedDSNError struct {
	err  error
	text string
}

func (e *redactedDSNError) Error() string { return e.text }

func (e *redactedDSNError) Unwrap() error { return e.err }

// redactDSNError rewrites the message of an error carrying a
// pgconn.ParseConfigError or a net/url error, the two parsers a DSN passes
// through.
//
// pgconn masks only the password shapes its patterns recognize, so
// "password = secret" (libpq allows spaces around '=') reaches its message
// verbatim; its connection string is replaced. The parser error it wraps is
// dropped whole: both of its parsers quote the token they stopped at, and
// which part of the DSN that token came from depends on the same malformed
// input -- an unencoded '/' in a URL password makes the rest of the password
// the database name, which is then quoted. Only pgconn's own reason is kept.
//
// net/url quotes the whole URL in its error, and the reason after it can
// quote the port, which is where a password whose '@' was dropped sits, so
// both are replaced.
func redactDSNError(err error) error {
	if err == nil {
		return nil
	}
	text := err.Error()
	changed := false
	var parseErr *pgconn.ParseConfigError
	if errors.As(err, &parseErr) {
		safe := *parseErr
		safe.ConnString = dsnPlaceholder
		reason := safe.Error()
		if cause := parseErr.Unwrap(); cause != nil {
			reason = strings.TrimSuffix(reason, " ("+cause.Error()+")")
		}
		text = replaceErrorText(text, parseErr.Error(), reason)
		changed = true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		text = replaceErrorText(
			text,
			urlErr.Error(),
			urlErr.Op+" `"+dsnPlaceholder+"`: malformed URL",
		)
		changed = true
	}
	if !changed {
		return err
	}
	return &redactedDSNError{err: err, text: text}
}

// replaceErrorText replaces original, the text of an error wrapped in the
// error whose text is text, with reason. A wrapper that does not quote its
// cause verbatim may still hold part of it, so text is then dropped too.
func replaceErrorText(text, original, reason string) string {
	if strings.Contains(text, original) {
		return strings.Replace(text, original, reason, 1)
	}
	return reason
}
