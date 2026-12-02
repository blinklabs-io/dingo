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

package drepquery

const sqliteUtxoStakingLiveAmountIndex = "idx_utxo_staking_amount"

// liveUtxo keeps the outputs with no row in utxo_spend, as sqlstore's liveUtxo
// does; this package cannot import sqlstore.
const liveUtxo = "NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = utxo.id)"

type dialectSQL struct {
	castType string
	active   string
	utxoJoin string
}

func sqlDialect(name string) dialectSQL {
	switch name {
	case "postgres":
		return dialectSQL{
			"BIGINT",
			"true",
			"JOIN utxo",
		}
	case "mysql":
		return dialectSQL{
			"UNSIGNED",
			"1",
			"JOIN utxo",
		}
	default:
		return dialectSQL{
			"INTEGER",
			"1",
			"JOIN utxo INDEXED BY " + sqliteUtxoStakingLiveAmountIndex,
		}
	}
}

// expiryClauses returns the paired CIP-0163 predicates for the inner (ax)
// and outer (a) account scopes.
func expiryClauses(expiryEpoch uint64) (string, string) {
	if expiryEpoch == 0 {
		return "", ""
	}
	return " AND (ax.expiration_epoch = 0 OR ax.expiration_epoch >= ?)",
		" AND (a.expiration_epoch = 0 OR a.expiration_epoch >= ?)"
}

func collectionExpiry(expiryEpoch uint64) (string, string) {
	inner, outer := expiryClauses(expiryEpoch)
	if inner != "" {
		inner = inner[1:] + " "
		outer = outer[1:] + " "
	}
	return inner, outer
}

// CollectionArgs returns the bind order shared by batch and by-type queries:
// inner expiry, inner collection, outer expiry, outer collection.
func CollectionArgs(values any, expiryEpoch uint64) []any {
	args := make([]any, 0, 4)
	if expiryEpoch > 0 {
		args = append(args, expiryEpoch)
	}
	args = append(args, values)
	if expiryEpoch > 0 {
		args = append(args, expiryEpoch)
	}
	return append(args, values)
}

// VotingPowerBatchSQL builds the aggregate credential voting-power query.
func VotingPowerBatchSQL(dialectName string, expiryEpoch uint64) string {
	dialect := sqlDialect(dialectName)
	innerExpiry, outerExpiry := collectionExpiry(expiryEpoch)
	return `
	SELECT a.drep AS drep, a.drep_type AS credential_tag,
		   COALESCE(SUM(
			   COALESCE(u.utxo_sum, 0)
			   + COALESCE(CAST(a.reward AS ` + dialect.castType + `), 0)
		   ), 0) AS stake
	FROM account a
	LEFT JOIN (
			SELECT ax.drep_type, ax.credential_tag, ax.staking_key,
				   COALESCE(SUM(CAST(utxo.amount AS ` + dialect.castType + `)), 0) AS utxo_sum
			FROM account ax
			` + dialect.utxoJoin + `
			         ON utxo.credential_tag = ax.credential_tag
			         AND utxo.staking_key = ax.staking_key
			         AND ` + liveUtxo + `
		WHERE ax.active = ` + dialect.active + ` ` + innerExpiry + `AND ax.drep IN ?
		GROUP BY ax.drep_type, ax.credential_tag, ax.staking_key
	) u ON u.credential_tag = a.credential_tag
		AND u.staking_key = a.staking_key
		AND u.drep_type = a.drep_type
	WHERE a.active = ` + dialect.active + ` ` + outerExpiry + `AND a.drep IN ?
	GROUP BY a.drep, a.drep_type
`
}

// VotingPowerByTypeSQL builds the predefined-DRep voting-power query. The
// inner subquery starts from the small, indexed set of accounts delegated to
// the requested drep_type(s) and joins outward to utxo (the account-first
// shape VotingPowerBatchSQL already uses), instead of scanning every live
// utxo row and probing account with a correlated EXISTS per row. On a live
// preview node with 2.86M live utxo rows
// and ~4,610 drep-delegated accounts, the correlated-EXISTS shape cost
// 620-650ms per call versus 16-35ms for this shape, with byte-identical
// results.
func VotingPowerByTypeSQL(dialectName string, expiryEpoch uint64) string {
	dialect := sqlDialect(dialectName)
	innerExpiry, outerExpiry := collectionExpiry(expiryEpoch)
	return `
		SELECT a.drep_type AS drep_type,
			   COALESCE(SUM(
				   COALESCE(u.utxo_sum, 0)
				   + COALESCE(CAST(a.reward AS ` + dialect.castType + `), 0)
			   ), 0) AS stake
		FROM account a
		LEFT JOIN (
			SELECT ax.credential_tag, ax.staking_key,
				   COALESCE(SUM(CAST(utxo.amount AS ` + dialect.castType + `)), 0) AS utxo_sum
			FROM account ax
			` + dialect.utxoJoin + `
				     ON utxo.credential_tag = ax.credential_tag
				     AND utxo.staking_key = ax.staking_key
				     AND ` + liveUtxo + `
			WHERE ax.active = ` + dialect.active + ` ` + innerExpiry + `AND ax.drep_type IN ?
			GROUP BY ax.credential_tag, ax.staking_key
		) u ON u.credential_tag = a.credential_tag
			AND u.staking_key = a.staking_key
		WHERE a.active = ` + dialect.active + ` ` + outerExpiry + `AND a.drep_type IN ?
		GROUP BY a.drep_type
	`
}
