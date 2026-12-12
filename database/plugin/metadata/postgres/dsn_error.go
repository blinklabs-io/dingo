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
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// dsnPlaceholder stands in for the connection string in a parse error.
const dsnPlaceholder = "***redacted***"

// keywordValueFailure is the text pgconn reports for a keyword/value DSN it
// cannot tokenize, once the connection string is replaced.
const keywordValueFailure = "cannot parse `" + dsnPlaceholder +
	"`: failed to parse as keyword/value"

// redactedDSNError carries a pgconn.ParseConfigError with a message that no
// longer quotes the connection string. errors.As still reaches the original.
type redactedDSNError struct {
	err  error
	text string
}

func (e *redactedDSNError) Error() string { return e.text }

func (e *redactedDSNError) Unwrap() error { return e.err }

// redactDSNError rewrites the message of an error carrying a
// pgconn.ParseConfigError. pgconn masks only the password shapes its
// patterns recognize, so "password = secret" (libpq allows spaces around
// '=') reaches its message verbatim. Its keyword/value tokenizer also quotes
// the token it stopped at, which for an unquoted password containing a space
// is part of the password, so that cause is dropped.
func redactDSNError(err error) error {
	var parseErr *pgconn.ParseConfigError
	if !errors.As(err, &parseErr) {
		return err
	}
	// ConnString is the only field Error reads that holds the DSN, so a copy
	// with it replaced keeps pgconn's reason for the failure.
	safe := *parseErr
	safe.ConnString = dsnPlaceholder
	reason := safe.Error()
	if strings.HasPrefix(reason, keywordValueFailure) {
		reason = keywordValueFailure
	}
	text := err.Error()
	original := parseErr.Error()
	if strings.Contains(text, original) {
		text = strings.Replace(text, original, reason, 1)
	} else {
		text = reason
	}
	return &redactedDSNError{err: err, text: text}
}
