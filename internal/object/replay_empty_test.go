package object

import (
	"testing"

	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// signEmpty signs a change with an empty payload on the author tree and
// returns its change id.
func (f *realFixture) signEmpty() string {
	f.t.Helper()
	f.author.Lock()
	defer f.author.Unlock()
	res, err := f.author.AddContent(f.ctx, objecttree.SignableChangeContent{
		Key:               f.keys.SignKey,
		ShouldBeEncrypted: true,
	})
	require.NoError(f.t, err)
	raw := res.RawChanges()
	require.Len(f.t, raw, 1)
	f.raw[raw[0].Id] = raw[0]
	return raw[0].Id
}

// An empty non-root change applies nothing and moves the watermark to its
// add-seq, on a cold restore and on an inbound delivery.
func TestReplay_EmptyPayloadAdvancesCursor(t *testing.T) {
	stores := map[string]func(f *realFixture, ids ...string){
		"own add-seq":    (*realFixture).storeEach,
		"shared add-seq": (*realFixture).store,
	}
	for name, store := range stores {
		t.Run(name, func(t *testing.T) {
			f := newRealFixture(t)
			ids := f.authorN(2)
			trailing := f.signEmpty()
			store(f, append(ids, trailing)...)

			h := newHooks()
			o := f.load(h.config(f.controller()))
			ctrl := o.Controller()
			assert.Equal(t, f.addSeqOf(trailing), ctrl.MaxAddSeq())
			assert.Nil(t, ctrl.ReplayWindow())
			assert.Equal(t, ids, h.appliedIds(0))
			assert.Equal(t, ids, h.offered, "an empty change is not offered to the gate")
			requireBlocks(t, o, 1, 2)

			inbound := f.signEmpty()
			_, err := f.deliver(o, inbound)
			require.NoError(t, err)
			assert.Equal(t, f.addSeqOf(inbound), ctrl.MaxAddSeq())
			assert.Equal(t, ids, h.appliedIds(0))
			requireBlocks(t, o, 1, 2)

			assert.Equal(t, f.addSeqOf(inbound), f.controller().MaxAddSeq(), "the watermark is persisted")
		})
	}
}
