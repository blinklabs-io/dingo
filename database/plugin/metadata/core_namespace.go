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
	"crypto/sha256"
	"encoding/hex"
)

// CoreNamespacePrefix starts the name of every consensus namespace derived
// from an adopted IndexerDB.
const CoreNamespacePrefix = "dingo_core_"

// IndexerProfileNamespacePrefix starts the name of every partial IndexerDB
// namespace derived from a configured metadata store.
const IndexerProfileNamespacePrefix = "dingo_indexer_"

// CoreNamespaceName names the consensus namespace belonging to an adopted API
// database and schema: a schema of that database on PostgreSQL, a database on
// the same server on MySQL. It is the prefix and the first 26 bytes of the
// SHA-256 of the database and schema names, hex-encoded, 63 bytes in all,
// which both servers' identifier limits permit.
func CoreNamespaceName(database, schema string) string {
	sum := sha256.Sum256([]byte(database + "\x00" + schema))
	return CoreNamespacePrefix + hex.EncodeToString(sum[:26])
}

// IndexerProfileNamespaceName names a partial IndexerDB namespace belonging
// to a configured database and schema. The profile is part of the digest so
// independent profiles cannot share tables. The prefix and first 24 bytes of
// SHA-256 fit both PostgreSQL and MySQL identifier limits.
func IndexerProfileNamespaceName(database, schema, profile string) string {
	sum := sha256.Sum256([]byte(database + "\x00" + schema + "\x00" + profile))
	return IndexerProfileNamespacePrefix + hex.EncodeToString(sum[:24])
}
