package space

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPayloadsTreeInfo_Complete(t *testing.T) {
	tests := []struct {
		name string
		info PayloadsTreeInfo
		want bool
	}{
		{name: "root-only tree", want: true},
		{name: "projected up to the last stored change", info: PayloadsTreeInfo{MaxAddSeq: 7, MaxStoredAddSeq: 7}, want: true},
		{name: "a redelivery moved LastAddSeq only", info: PayloadsTreeInfo{LastAddSeq: 9, MaxAddSeq: 7, MaxStoredAddSeq: 7}, want: true},
		{name: "a stored change is not projected", info: PayloadsTreeInfo{MaxAddSeq: 6, MaxStoredAddSeq: 7}},
		{name: "rebuild pending", info: PayloadsTreeInfo{MaxAddSeq: 7, MaxStoredAddSeq: 7, ReindexPending: true}},
		{name: "replay window open", info: PayloadsTreeInfo{MaxAddSeq: 7, MaxStoredAddSeq: 7, ReplayWindowOpen: true}},
		{name: "stale handler version", info: PayloadsTreeInfo{MaxAddSeq: 7, MaxStoredAddSeq: 7, Stale: true}},
		{name: "parked change", info: PayloadsTreeInfo{MaxAddSeq: 7, MaxStoredAddSeq: 7, Health: ObjectHealth{ParkedCount: 1}}},
		{name: "unsatisfied upgrade mark", info: PayloadsTreeInfo{MaxAddSeq: 7, MaxStoredAddSeq: 7, Health: ObjectHealth{UpgradeMarks: map[string]int{"*": 1}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.info.Complete())
		})
	}
}
