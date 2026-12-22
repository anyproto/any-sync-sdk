package spaceimpl

import (
	"context"
	"errors"

	"github.com/anyproto/any-sync-sdk/internal/payloads"
	"github.com/anyproto/any-sync-sdk/space"
)

// payloadsView implements space.PayloadsView — the public read-only
// surface over the space's payloads objects, exposing the cleartext row
// fields only. This is what the filenode-v2 broker indexes from; it
// works identically with and without the space key (Sealed reflects
// which case the reader is in).
type payloadsView struct {
	s    *spaceImpl
	keys *aclKeyProvider
}

// ListObjects enumerates the materialized payloads objects by their
// tree root's changeType — the signed, content-addressed class marker,
// so the set can't be spoofed and needs no collection-name parsing.
func (v *payloadsView) ListObjects(ctx context.Context) ([]string, error) {
	return v.s.store.TreeIdsByChangeType(ctx, payloads.ChangeType)
}

// InspectObjects classifies non-deleted, non-system head entries and returns
// materialized payloads trees with replay watermarks alongside any entries
// that could not be safely classified.
func (v *payloadsView) InspectObjects(ctx context.Context) (space.PayloadsInspection, error) {
	return v.s.store.InspectTreeIdsByChangeType(ctx, payloads.ChangeType)
}

// ListRows reads every live row of one payloads object and maps it to
// the public cleartext shape. Unsealing is attempted best-effort purely
// to report Sealed truthfully (a keyless reader stays Sealed — the
// broker view); the opened secrets are never surfaced. A deleted
// object, and a deleted owner's rows, list nothing.
func (v *payloadsView) ListRows(ctx context.Context, payloadsObjectId string) ([]space.PayloadRow, error) {
	if payloadsObjectId == "" {
		return nil, errors.New("spaceimpl: payloads view: payloadsObjectId required")
	}
	deleted, err := v.s.store.TreeDeleted(ctx, payloadsObjectId)
	if err != nil || deleted {
		return nil, err
	}
	rows, err := (&PayloadsAPI{s: v.s, keys: v.keys}).listRowsIn(ctx, payloadsObjectId)
	if err != nil {
		return nil, err
	}
	out := make([]space.PayloadRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, space.PayloadRow{
			FileId:      row.Id,
			RootCid:     row.RootCid,
			Size:        row.Size,
			NetworkSign: row.NetworkSign,
			Author:      row.Author,
			ObjectId:    row.ObjectId,
			Sealed:      row.Sealed,
		})
	}
	return out, nil
}

// Payloads returns the read-only payloads view. See space.PayloadsView.
func (s *spaceImpl) Payloads() space.PayloadsView {
	return &payloadsView{s: s, keys: &aclKeyProvider{s: s}}
}

var (
	_ space.PayloadsView      = (*payloadsView)(nil)
	_ space.PayloadsInspector = (*payloadsView)(nil)
)
