package spaceimpl

import (
	"context"
	"encoding/json"

	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
)

// derivePayloadV1 is the structured SpaceHeaderPayload the SDK writes for
// derived spaces. It carries:
//   - Seed: the consumer's derivation seed, so per-seed id uniqueness is
//     preserved (the payload is hashed into the derived spaceId);
//   - Type: the app-level SpaceType tag, so the type is intrinsic to the
//     space header and recoverable on cold restore without the
//     tech-space index or the in-space spaceIndex object.
//
// JSON is used for a deterministic, self-describing encoding (Go marshals
// struct fields in declaration order, so the bytes are stable for a given
// value — required because they feed the content-addressed id).
type derivePayloadV1 struct {
	V    int    `json:"v"`
	Seed []byte `json:"seed,omitempty"`
	Type string `json:"type"`
}

// derivePayloadVersion is the only supported derivePayloadV1.V value.
const derivePayloadVersion = 1

// encodeDerivePayload packs the seed + app SpaceType tag for the derive
// header payload.
func encodeDerivePayload(seed []byte, spaceType string) []byte {
	b, err := json.Marshal(derivePayloadV1{V: derivePayloadVersion, Seed: seed, Type: spaceType})
	if err != nil {
		// json.Marshal of this concrete struct cannot fail; fall back to
		// the raw seed so derivation still works (type unrecoverable).
		return seed
	}
	return b
}

// decodeDerivePayload extracts the app SpaceType tag from a header
// payload written by encodeDerivePayload. ok is false for payloads that
// are not in this format (e.g. raw-seed legacy or onetoone info).
func decodeDerivePayload(b []byte) (spaceType string, ok bool) {
	if len(b) == 0 {
		return "", false
	}
	var p derivePayloadV1
	if err := json.Unmarshal(b, &p); err != nil || p.V != derivePayloadVersion {
		return "", false
	}
	return p.Type, true
}

// headerSpaceType returns a space's app-level SpaceType from its
// header: the structured SpaceHeaderPayload of an SDK-derived space,
// else the on-wire header SpaceType, which is the type of a created one.
func headerSpaceType(hdr *spacesyncproto.SpaceHeader) string {
	if t, ok := decodeDerivePayload(hdr.SpaceHeaderPayload); ok && t != "" {
		return t
	}
	return hdr.SpaceType
}

// residentHeader returns the header of a space that is already
// resident, nil when it is not or the header does not parse. It never
// loads the space, and waits for a load in flight.
func (s *Service) residentHeader(ctx context.Context, spaceId string) *spacesyncproto.SpaceHeader {
	handle, ok := s.app.PickSpace(ctx, spaceId)
	if !ok {
		return nil
	}
	return spaceHeader(ctx, handle)
}

// aclOwner returns the account identity of the ACL's owner. It is empty
// for a 1-1 space, whose owner is a shared key no account holds.
func aclOwner(acl list.AclList) string {
	if acl == nil {
		return ""
	}
	acl.RLock()
	defer acl.RUnlock()
	state := acl.AclState()
	if state.IsOneToOne() {
		return ""
	}
	for _, acc := range state.CurrentAccounts() {
		if acc.Permissions == list.AclPermissionsOwner {
			return acc.PubKey.Account()
		}
	}
	return ""
}

// spaceHeader returns the header of a loaded space, nil when it does
// not parse.
func spaceHeader(ctx context.Context, handle anysyncx.SpaceHandle) *spacesyncproto.SpaceHeader {
	desc, err := handle.Inner().Description(ctx)
	if err != nil || desc.SpaceHeader == nil {
		return nil
	}
	return anysyncx.DecodeSpaceHeader(desc.SpaceHeader.RawHeader)
}
