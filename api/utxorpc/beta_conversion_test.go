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
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	betacardano "github.com/utxorpc/go-codegen/utxorpc/v1beta/cardano"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func sampleScalar(fd protoreflect.FieldDescriptor) protoreflect.Value {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	case protoreflect.EnumKind:
		return protoreflect.ValueOfEnum(1)
	case protoreflect.Int32Kind, protoreflect.Sint32Kind,
		protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(1)
	case protoreflect.Int64Kind, protoreflect.Sint64Kind,
		protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(1)
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(1)
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(1)
	case protoreflect.FloatKind:
		return protoreflect.ValueOfFloat32(1)
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(1)
	case protoreflect.StringKind:
		return protoreflect.ValueOfString("x")
	case protoreflect.BytesKind:
		return protoreflect.ValueOfBytes([]byte{1})
	default:
		panic("no sample for " + fd.Kind().String())
	}
}

// setSampleField sets fd on msg to a non-default value: one element for a
// list, one entry for a map, an empty message for a message field.
func setSampleField(msg protoreflect.Message, fd protoreflect.FieldDescriptor) {
	switch {
	case fd.IsMap():
		m := msg.Mutable(fd).Map()
		value := m.NewValue()
		if fd.MapValue().Message() == nil {
			value = sampleScalar(fd.MapValue())
		}
		m.Set(sampleScalar(fd.MapKey()).MapKey(), value)
	case fd.IsList():
		l := msg.Mutable(fd).List()
		if fd.Message() != nil {
			l.Append(l.NewElement())
		} else {
			l.Append(sampleScalar(fd))
		}
	case fd.Message() != nil:
		msg.Set(fd, msg.NewField(fd))
	default:
		msg.Set(fd, sampleScalar(fd))
	}
}

// Every field of every v1alpha message that has a v1beta counterpart
// converts: a field the converter cannot carry would fail a whole v1beta
// response, as map fields once failed every ReadGenesis.
func TestBetaConversionCoversEveryAlphaField(t *testing.T) {
	t.Parallel()
	var checked int
	protoregistry.GlobalTypes.RangeMessages(
		func(mt protoreflect.MessageType) bool {
			md := mt.Descriptor()
			suffix, ok := strings.CutPrefix(
				string(md.FullName()),
				alphaPackagePrefix,
			)
			if !ok || md.IsMapEntry() {
				return true
			}
			if _, err := protoregistry.GlobalTypes.FindMessageByName(
				protoreflect.FullName(betaPackagePrefix + suffix),
			); err != nil {
				// Reached only as an element of a converted message.
				return true
			}
			for i := range md.Fields().Len() {
				fd := md.Fields().Get(i)
				msg := mt.New()
				setSampleField(msg, fd)
				beta, err := alphaToBetaMessage(msg.Interface())
				if assert.NoError(t, err, "%s", fd.FullName()) {
					_, err = proto.Marshal(beta)
					assert.NoError(t, err, "%s", fd.FullName())
				}
				checked++
			}
			return true
		},
	)
	require.Positive(t, checked)
}

func TestBetaConversionCarriesGenesisMaps(t *testing.T) {
	t.Parallel()
	alpha := &cardano.Genesis{
		AvvmDistr:        map[string]string{"avvm": "10"},
		BootStakeholders: map[string]uint64{"stake": 2},
		InitialFunds: map[string]*cardano.BigInt{
			"addr": {BigInt: &cardano.BigInt_Int{Int: 5}},
		},
	}
	converted, err := alphaToBetaMessage(alpha)
	require.NoError(t, err)
	beta, ok := converted.(*betacardano.Genesis)
	require.True(t, ok, "converted to %T", converted)
	require.Equal(t, map[string]string{"avvm": "10"}, beta.GetAvvmDistr())
	require.Equal(t, map[string]uint64{"stake": 2}, beta.GetBootStakeholders())
	require.Equal(t, int64(5), beta.GetInitialFunds()["addr"].GetInt())
}

// v1beta has no EvalError or EvalTrace: both arrive as EvalReport, which
// shares their message field.
func TestBetaConversionReportsEvalErrorsAndTraces(t *testing.T) {
	t.Parallel()
	alpha := &cardano.TxEval{
		Errors: []*cardano.EvalError{{Msg: "script failed"}},
		Traces: []*cardano.EvalTrace{{Msg: "trace line"}},
	}
	converted, err := alphaToBetaMessage(alpha)
	require.NoError(t, err)
	beta, ok := converted.(*betacardano.TxEval)
	require.True(t, ok, "converted to %T", converted)
	require.Len(t, beta.GetErrors(), 1)
	require.Equal(t, "script failed", beta.GetErrors()[0].GetMsg())
	require.Len(t, beta.GetTraces(), 1)
	require.Equal(t, "trace line", beta.GetTraces()[0].GetMsg())
}

// v1beta has no purpose for a guarding redeemer. cardano-node serves it with
// purpose UNSPECIFIED, listed after every other purpose, so the transaction
// and any block holding it still convert.
func TestBetaGuardingRedeemerHasUnspecifiedPurpose(t *testing.T) {
	t.Parallel()
	tx := richConwayTx(t)
	tx.WitnessSet.WsRedeemers.Redeemers[lcommon.RedeemerKey{
		Tag:   lcommon.RedeemerTagGuarding,
		Index: 0,
	}] = lcommon.RedeemerValue{
		Data:    lcommon.Datum{Data: data.NewInteger(big.NewInt(1))},
		ExUnits: lcommon.ExUnits{Memory: 1, Steps: 1},
	}

	_, err := wireV1Alpha.cardanoTx(tx)
	require.NoError(t, err)

	alphaTx, err := wireV1Beta.cardanoTx(tx)
	require.NoError(t, err)
	converted, err := alphaToBetaMessage(alphaTx)
	require.NoError(t, err)
	betaTx, ok := converted.(*betacardano.Tx)
	require.True(t, ok, "converted to %T", converted)
	redeemers := betaTx.GetWitnesses().GetRedeemers()
	require.Len(t, redeemers, 3)
	last := redeemers[len(redeemers)-1]
	require.Equal(
		t,
		betacardano.RedeemerPurpose_REDEEMER_PURPOSE_UNSPECIFIED,
		last.GetPurpose(),
	)
	require.Equal(t, uint32(0), last.GetIndex())
	require.Equal(t, uint64(1), last.GetExUnits().GetSteps())
	require.Equal(
		t,
		betacardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
		redeemers[0].GetPurpose(),
	)
}

// gouroboros converts no Byron block or transaction, so v1alpha answers with
// empty messages; v1beta answers with the same instead of failing.
func TestBetaByronBlockAndTxConvertLikeAlpha(t *testing.T) {
	t.Parallel()
	block := &byron.ByronMainBlock{
		Body: byron.ByronMainBlockBody{
			TxPayload: []byron.ByronTransaction{{
				Body: byron.ByronTransactionBody{
					TxOutputs: []byron.ByronTransactionOutput{
						{OutputAmount: 1},
					},
				},
			}},
		},
	}
	require.Len(t, block.Transactions(), 1)

	alphaBlock, err := wireV1Alpha.cardanoBlock(block)
	require.NoError(t, err)
	betaBlock, err := wireV1Beta.cardanoBlock(block)
	require.NoError(t, err)
	require.True(t, proto.Equal(alphaBlock, betaBlock))
	_, err = alphaToBetaMessage(betaBlock)
	require.NoError(t, err)

	tx := block.Transactions()[0]
	alphaTx, err := wireV1Alpha.cardanoTx(tx)
	require.NoError(t, err)
	betaTx, err := wireV1Beta.cardanoTx(tx)
	require.NoError(t, err)
	require.True(t, proto.Equal(alphaTx, betaTx))
}
