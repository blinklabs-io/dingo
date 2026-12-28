// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"bytes"
	"slices"
)

// costModelsKey is the protocol_param_update entry holding cost_models.
const costModelsKey = 18

// parameterChangeAction is the gov_action constructor of a
// parameter_change_action: [0, gov_action_id / nil, protocol_param_update,
// policy_hash / nil].
const parameterChangeAction = 0

// costModelLocator returns the protocol_param_update inside a sample, or nil
// when the sample does not carry one, and a function that rebuilds the
// sample around a replacement update.
type costModelLocator func([]byte) ([]byte, func([]byte) []byte)

// costModelUpdateLocators find the protocol_param_update inside a sample of
// each rule whose expected output carries one. The reference re-encodes
// cost_models from a Haskell Map, which always emits languages in ascending
// order, while Dingo's update types re-emit the bytes they decoded so that
// transaction hashes hold. The two orders are the same value, and the
// order inside a parameter update is never hashed on its own: a transaction
// hashes its body's original bytes.
var costModelUpdateLocators = map[string]costModelLocator{
	"protocol-param-update": func(item []byte) ([]byte, func([]byte) []byte) {
		return item, func(update []byte) []byte { return update }
	},
	"gov-action":         parameterChangeUpdate,
	"proposal-procedure": proposalProcedureUpdate,
}

// orderCostModels sorts the cost_models map of the protocol_param_update a
// normalized sample carries, so that the comparison does not depend on the
// order its languages were written in. Every other map keeps its order: key
// order is observable in Cardano, and the dataset's normalization rules keep
// it. A sample of another rule, or of a shape the locator does not
// recognize, is returned unchanged and is compared as it is.
func orderCostModels(rule string, normalized []byte) []byte {
	locate, ok := costModelUpdateLocators[rule]
	if !ok {
		return normalized
	}
	update, rebuild := locate(normalized)
	if update == nil {
		return normalized
	}
	entries, ok := splitDefiniteMap(update)
	if !ok {
		return normalized
	}
	changed := false
	for i := range entries {
		if !isUnsignedKey(entries[i].key, costModelsKey) {
			continue
		}
		models, ok := splitDefiniteMap(entries[i].value)
		if !ok {
			return normalized
		}
		slices.SortStableFunc(models, func(a, b cborPair) int {
			return compareCanonicalKeys(a.key, b.key)
		})
		entries[i].value = joinDefiniteMap(models)
		changed = true
	}
	if !changed {
		return normalized
	}
	return rebuild(joinDefiniteMap(entries))
}

// parameterChangeUpdate locates the protocol_param_update of a
// parameter_change_action, and rebuilds the action around a replacement.
func parameterChangeUpdate(item []byte) ([]byte, func([]byte) []byte) {
	elements, ok := splitDefiniteArray(item)
	if !ok || len(elements) != 4 ||
		!isUnsignedKey(elements[0], parameterChangeAction) {
		return nil, nil
	}
	return elements[2], func(update []byte) []byte {
		elements[2] = update
		return joinDefiniteArray(elements)
	}
}

// proposalProcedureUpdate locates the protocol_param_update of a proposal
// procedure ([deposit, reward_account, gov_action, anchor]) whose action is
// a parameter change.
func proposalProcedureUpdate(item []byte) ([]byte, func([]byte) []byte) {
	elements, ok := splitDefiniteArray(item)
	if !ok || len(elements) != 4 {
		return nil, nil
	}
	update, rebuildAction := parameterChangeUpdate(elements[2])
	if update == nil {
		return nil, nil
	}
	return update, func(replacement []byte) []byte {
		elements[2] = rebuildAction(replacement)
		return joinDefiniteArray(elements)
	}
}

type cborPair struct {
	key   []byte
	value []byte
}

// splitDefiniteArray returns the encoded elements of a normalized definite
// array. Normalized CBOR is a fixed point of the normalizer, so each element
// it returns is that element's exact bytes.
func splitDefiniteArray(data []byte) ([][]byte, bool) {
	n := cborNormalizer{data: data}
	head, err := n.readHead()
	if err != nil || head.major != 4 || head.indefinite {
		return nil, false
	}
	elements := make([][]byte, 0, min(head.argument, uint64(len(data))))
	for range head.argument {
		element, err := n.item(1)
		if err != nil {
			return nil, false
		}
		elements = append(elements, element)
	}
	if n.off != len(data) {
		return nil, false
	}
	return elements, true
}

// splitDefiniteMap returns the encoded entries of a normalized definite map,
// in order and with any duplicate keys kept.
func splitDefiniteMap(data []byte) ([]cborPair, bool) {
	n := cborNormalizer{data: data}
	head, err := n.readHead()
	if err != nil || head.major != 5 || head.indefinite {
		return nil, false
	}
	entries := make([]cborPair, 0, min(head.argument, uint64(len(data))))
	for range head.argument {
		key, err := n.item(1)
		if err != nil {
			return nil, false
		}
		value, err := n.item(1)
		if err != nil {
			return nil, false
		}
		entries = append(entries, cborPair{key: key, value: value})
	}
	if n.off != len(data) {
		return nil, false
	}
	return entries, true
}

func joinDefiniteArray(elements [][]byte) []byte {
	encoded := encodeHead(4, uint64(len(elements)))
	for _, element := range elements {
		encoded = append(encoded, element...)
	}
	return encoded
}

func joinDefiniteMap(entries []cborPair) []byte {
	encoded := encodeHead(5, uint64(len(entries)))
	for _, entry := range entries {
		encoded = append(encoded, entry.key...)
		encoded = append(encoded, entry.value...)
	}
	return encoded
}

// isUnsignedKey reports whether encoded is the minimal encoding of value,
// which normalization guarantees for every unsigned integer.
func isUnsignedKey(encoded []byte, value uint64) bool {
	return bytes.Equal(encoded, encodeHead(0, value))
}

// compareCanonicalKeys orders encoded keys as RFC 8949 core deterministic
// encoding does: shorter first, then bytewise. For unsigned integers in
// minimal encoding that is ascending numeric order, which is the order a
// Haskell Map of languages encodes in.
func compareCanonicalKeys(a, b []byte) int {
	if len(a) != len(b) {
		return len(a) - len(b)
	}
	return bytes.Compare(a, b)
}
