package spaceimpl

import (
	"context"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/space"
)

// modifyResult converts w into space.ModifyResult and attaches the space's StoreEpoch.
func (s *spaceImpl) modifyResult(ctx context.Context, w object.WriteResult) space.ModifyResult {
	var epoch string
	if s != nil && s.store != nil {
		epoch = s.store.CachedStoreEpoch()
		if epoch == "" {
			epoch, _ = s.store.Generation(ctx)
		}
	}
	res := modifyResultFromWrite(w)
	res.StoreEpoch = epoch
	return res
}

// modifyResultFromWrite copies an object.WriteResult's fields and rejections into space.ModifyResult.
func modifyResultFromWrite(w object.WriteResult) space.ModifyResult {
	return space.ModifyResult{
		VersionId:  w.VersionId,
		ChangeId:   w.ChangeId,
		RecordIds:  w.RecordIds,
		Rejections: convertRejections(w.Rejections),
		ApplySeq:   w.ApplySeq,
		TraceIds:   w.TraceIds,
	}
}

func convertRejections(rs []crdt.OpRejection) []space.OpRejection {
	if len(rs) == 0 {
		return nil
	}
	out := make([]space.OpRejection, len(rs))
	for i, r := range rs {
		reason := ""
		if r.Err != nil {
			reason = r.Err.Error()
		}
		out[i] = space.OpRejection{
			RecordIndex: r.RecordIndex,
			RecordId:    r.RecordId,
			OpIndex:     r.OpIndex,
			Reason:      reason,
			ReasonErr:   r.Err,
		}
	}
	return out
}
