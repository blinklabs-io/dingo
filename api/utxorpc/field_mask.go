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
	"fmt"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// responseMask is a request's field_mask resolved against the message type it
// selects fields of. A nil *responseMask keeps every field.
type responseMask struct {
	root *maskNode
}

// maskNode selects fields of one message by field number, or the whole
// message.
type maskNode struct {
	whole  bool
	fields map[protoreflect.FieldNumber]*maskNode
}

// newResponseMask resolves mask against target, the v1alpha (or, for ReadState,
// v1beta) message the method applies the mask to. For a v1beta service the
// paths name fields of target's v1beta counterpart, so a v1beta-only field
// such as TxOutput.original_cbor is selectable there and invalid in v1alpha.
//
// A path segment is a proto field name or its JSON (lowerCamel) name; protoc
// rejects a message whose JSON names collide, so either spelling is
// unambiguous. As in FieldMask's own definition, only the last segment may
// name a repeated or map field. A path that does not resolve is
// InvalidArgument: ignoring it would answer with data the client meant to
// exclude, or with an empty message indistinguishable from no data.
func newResponseMask(
	mask *fieldmaskpb.FieldMask,
	target proto.Message,
	version wireVersion,
) (*responseMask, error) {
	paths := mask.GetPaths()
	if len(paths) == 0 {
		return nil, nil
	}
	md := target.ProtoReflect().Descriptor()
	if version == wireV1Beta {
		var err error
		if md, err = betaDescriptor(md); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	root := newMaskNode()
	for _, path := range paths {
		if err := root.add(md, path); err != nil {
			return nil, connect.NewError(
				connect.CodeInvalidArgument,
				fmt.Errorf("field_mask path %q: %w", path, err),
			)
		}
	}
	return &responseMask{root: root}, nil
}

func newMaskNode() *maskNode {
	return &maskNode{fields: map[protoreflect.FieldNumber]*maskNode{}}
}

// betaDescriptor returns the v1beta counterpart of a v1alpha message type, or
// md itself when it is not a v1alpha type.
func betaDescriptor(
	md protoreflect.MessageDescriptor,
) (protoreflect.MessageDescriptor, error) {
	suffix, isAlpha := strings.CutPrefix(
		string(md.FullName()),
		alphaPackagePrefix,
	)
	if !isAlpha {
		return md, nil
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByName(
		protoreflect.FullName(betaPackagePrefix + suffix),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"no v1beta counterpart of %s: %w",
			md.FullName(),
			err,
		)
	}
	return mt.Descriptor(), nil
}

func (n *maskNode) add(md protoreflect.MessageDescriptor, path string) error {
	segments := strings.Split(path, ".")
	numbers := make([]protoreflect.FieldNumber, len(segments))
	for i, segment := range segments {
		fields := md.Fields()
		fd := fields.ByName(protoreflect.Name(segment))
		if fd == nil {
			fd = fields.ByJSONName(segment)
		}
		if fd == nil {
			return fmt.Errorf("%s has no field %q", md.FullName(), segment)
		}
		numbers[i] = fd.Number()
		if i == len(segments)-1 {
			break
		}
		if fd.IsList() || fd.IsMap() || fd.Message() == nil {
			return fmt.Errorf(
				"%s is not a singular message field",
				fd.FullName(),
			)
		}
		md = fd.Message()
	}
	node := n
	for i, num := range numbers {
		child, seen := node.fields[num]
		switch {
		case seen && child.whole:
			// An earlier path already keeps this field whole.
			return nil
		case i == len(numbers)-1:
			node.fields[num] = &maskNode{whole: true}
			return nil
		case !seen:
			child = newMaskNode()
			node.fields[num] = child
		}
		node = child
	}
	return nil
}

// apply clears, in place, every field of msg the mask does not select. msg
// must be of the type the mask was resolved against, or its v1alpha
// counterpart. Fields are matched by number: v1alpha and v1beta share field
// numbers for every singular field a path can pass through, and the fields
// they number differently all sit below repeated fields, which a path can only
// keep whole.
//
// Apply it after every budget charge, so limits stay those of the full
// response, and never to a message another request can read. Masking is
// idempotent, so a message one response reuses (a WatchTx undo carries the
// transaction its apply sent) may be masked again.
func (m *responseMask) apply(msg proto.Message) {
	if m == nil || msg == nil {
		return
	}
	ref := msg.ProtoReflect()
	if !ref.IsValid() {
		return
	}
	m.root.prune(ref)
}

func (n *maskNode) prune(msg protoreflect.Message) {
	msg.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		child, keep := n.fields[fd.Number()]
		switch {
		case !keep:
			msg.Clear(fd)
		case !child.whole && fd.Message() != nil && !fd.IsList() && !fd.IsMap():
			child.prune(v.Message())
		}
		return true
	})
	if unknown := msg.GetUnknown(); len(unknown) > 0 {
		msg.SetUnknown(n.pruneUnknown(unknown))
	}
}

// pruneUnknown filters the wire-encoded fields a v1alpha message carries for
// its v1beta counterpart (see addUnknown). Those are all repeated or scalar,
// so a selected one is kept whole.
func (n *maskNode) pruneUnknown(
	raw protoreflect.RawFields,
) protoreflect.RawFields {
	var kept protoreflect.RawFields
	for len(raw) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(raw)
		valLen := -1
		if tagLen >= 0 {
			valLen = protowire.ConsumeFieldValue(num, typ, raw[tagLen:])
		}
		if valLen < 0 {
			// Malformed: leave the rest for the encoder to report.
			return append(kept, raw...)
		}
		size := tagLen + valLen
		if _, keep := n.fields[num]; keep {
			kept = append(kept, raw[:size]...)
		}
		raw = raw[size:]
	}
	return kept
}

// applyEach applies m to every item.
func applyEach[T proto.Message](m *responseMask, items []T) {
	if m == nil {
		return
	}
	for _, item := range items {
		m.apply(item)
	}
}
