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
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// The v1alpha and v1beta cardano messages share most field numbers but are not
// wire-compatible: GovernanceAction.info_action is a varint in v1alpha and a
// message in v1beta, the Asset quantity oneof became a single field, and
// v1beta adds fields (Tx.votes, WitnessSet.redeemers and bootstrap_witnesses,
// TxOutput.original_cbor) that gouroboros does not build. The method
// implementations therefore stay on the v1alpha messages, and the v1beta
// services marshal every response through betaCodec, which converts it to the
// matching v1beta message first.

const (
	alphaPackagePrefix = "utxorpc.v1alpha."
	betaPackagePrefix  = "utxorpc.v1beta."

	alphaAssetMessage            protoreflect.FullName = "utxorpc.v1alpha.cardano.Asset"
	alphaMultiassetMessage       protoreflect.FullName = "utxorpc.v1alpha.cardano.Multiasset"
	alphaGovernanceActionMessage protoreflect.FullName = "utxorpc.v1alpha.cardano.GovernanceAction"

	assetMintCoinField          protoreflect.FieldNumber = 3
	assetQuantityField          protoreflect.FieldNumber = 2
	multiassetRedeemerField     protoreflect.FieldNumber = 3
	governanceActionInfoActionF protoreflect.FieldNumber = 7
)

// wireVersion selects the UTxO RPC schema version a service instance answers
// in. The zero value is v1alpha.
type wireVersion uint8

const (
	wireV1Alpha wireVersion = iota
	wireV1Beta
)

// betaCodec is a connect codec for the v1beta services. It converts a v1alpha
// response message to its v1beta counterpart before encoding, and decodes
// requests unchanged because the request messages are wire-compatible.
// Messages that are not v1alpha (connect's own error and envelope messages)
// are encoded as they are.
type betaCodec struct {
	name string
	json bool
}

var _ connect.Codec = (*betaCodec)(nil)

// betaCodecOptions returns the codecs a v1beta handler must be built with, one
// per encoding connect serves by default.
func betaCodecOptions() []connect.Option {
	return []connect.Option{
		connect.WithCodec(&betaCodec{name: "proto"}),
		connect.WithCodec(&betaCodec{name: "json", json: true}),
		connect.WithCodec(&betaCodec{name: "json; charset=utf-8", json: true}),
	}
}

func (c *betaCodec) Name() string { return c.name }

func (c *betaCodec) Marshal(message any) ([]byte, error) {
	msg, ok := message.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("%T doesn't implement proto.Message", message)
	}
	msg, err := alphaToBetaMessage(msg)
	if err != nil {
		return nil, err
	}
	if c.json {
		return protojson.MarshalOptions{}.Marshal(msg)
	}
	return proto.Marshal(msg)
}

func (c *betaCodec) Unmarshal(data []byte, message any) error {
	msg, ok := message.(proto.Message)
	if !ok {
		return fmt.Errorf("%T doesn't implement proto.Message", message)
	}
	var err error
	if c.json {
		err = protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(
			data,
			msg,
		)
	} else {
		err = proto.Unmarshal(data, msg)
	}
	if err != nil {
		return fmt.Errorf("unmarshal into %T: %w", message, err)
	}
	return nil
}

// alphaToBetaMessage returns the v1beta message equivalent to msg, or msg
// itself when it is not a v1alpha message.
func alphaToBetaMessage(msg proto.Message) (proto.Message, error) {
	name := string(msg.ProtoReflect().Descriptor().FullName())
	suffix, isAlpha := strings.CutPrefix(name, alphaPackagePrefix)
	if !isAlpha {
		return msg, nil
	}
	messageType, err := protoregistry.GlobalTypes.FindMessageByName(
		protoreflect.FullName(betaPackagePrefix + suffix),
	)
	if err != nil {
		return nil, fmt.Errorf("no v1beta counterpart of %s: %w", name, err)
	}
	beta := messageType.New()
	if err := convertAlphaToBeta(msg.ProtoReflect(), beta); err != nil {
		return nil, fmt.Errorf("convert %s to v1beta: %w", name, err)
	}
	return beta.Interface(), nil
}

// convertAlphaToBeta copies every populated field of src into dst, matching
// fields by number. A field v1beta has no counterpart for is an error unless
// it is one of the known, deliberately dropped fields, so a schema change that
// is not handled here fails loudly rather than being sent half-empty.
//
// Unknown fields on src are decoded into dst: the v1alpha messages carry the
// v1beta-only fields as wire bytes (see attachBetaTxFields), which is how a
// value the v1alpha schema cannot hold travels with the message it belongs to.
func convertAlphaToBeta(src protoreflect.Message, dst protoreflect.Message) error {
	var rangeErr error
	src.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		rangeErr = convertAlphaField(dst, fd, v)
		return rangeErr == nil
	})
	if rangeErr != nil {
		return rangeErr
	}
	if unknown := src.GetUnknown(); len(unknown) > 0 {
		if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(
			unknown,
			dst.Interface(),
		); err != nil {
			return fmt.Errorf("decode v1beta-only fields: %w", err)
		}
	}
	return nil
}

func convertAlphaField(
	dst protoreflect.Message,
	fd protoreflect.FieldDescriptor,
	v protoreflect.Value,
) error {
	dstFields := dst.Descriptor().Fields()
	var dfd protoreflect.FieldDescriptor
	switch owner := fd.ContainingMessage().FullName(); {
	case owner == alphaAssetMessage && fd.Number() == assetMintCoinField:
		// v1alpha splits the quantity into output_coin and mint_coin; v1beta
		// has one signed quantity field for both.
		dfd = dstFields.ByNumber(assetQuantityField)
	case owner == alphaMultiassetMessage &&
		fd.Number() == multiassetRedeemerField:
		// v1beta carries redeemers only in WitnessSet.
		return nil
	case owner == alphaGovernanceActionMessage &&
		fd.Number() == governanceActionInfoActionF:
		// v1alpha encodes InfoAction as a bare uint32, v1beta as an empty
		// message. The v1alpha value carries no information.
		dfd = dstFields.ByNumber(fd.Number())
		if dfd == nil || dfd.Message() == nil {
			return errors.New("GovernanceAction.info_action is not a message")
		}
		dst.Set(dfd, dst.NewField(dfd))
		return nil
	default:
		dfd = dstFields.ByNumber(fd.Number())
	}
	if dfd == nil {
		return fmt.Errorf(
			"%s has no v1beta field %d",
			fd.FullName(),
			fd.Number(),
		)
	}
	if fd.Kind() != dfd.Kind() ||
		fd.IsList() != dfd.IsList() ||
		fd.IsMap() != dfd.IsMap() ||
		(fd.IsMap() && (fd.MapKey().Kind() != dfd.MapKey().Kind() ||
			fd.MapValue().Kind() != dfd.MapValue().Kind())) {
		return fmt.Errorf(
			"%s is not wire-compatible with %s",
			fd.FullName(),
			dfd.FullName(),
		)
	}
	switch {
	case fd.IsMap():
		dstMap := dst.Mutable(dfd).Map()
		var mapErr error
		v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
			if fd.MapValue().Message() == nil {
				dstMap.Set(k, mv)
				return true
			}
			elem := dstMap.NewValue()
			mapErr = convertAlphaToBeta(mv.Message(), elem.Message())
			dstMap.Set(k, elem)
			return mapErr == nil
		})
		return mapErr
	case fd.IsList():
		srcList := v.List()
		dstList := dst.Mutable(dfd).List()
		for i := range srcList.Len() {
			if fd.Message() == nil {
				dstList.Append(srcList.Get(i))
				continue
			}
			elem := dstList.NewElement()
			if err := convertAlphaToBeta(
				srcList.Get(i).Message(),
				elem.Message(),
			); err != nil {
				return err
			}
			dstList.Append(elem)
		}
	case fd.Message() != nil:
		return convertAlphaToBeta(v.Message(), dst.Mutable(dfd).Message())
	default:
		dst.Set(dfd, v)
	}
	return nil
}
