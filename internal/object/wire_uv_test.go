package object

import (
	"context"
	"math"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

func TestCodec_ProtoAndFormatVersion_EncodeDecodeAndRejection(t *testing.T) {
	a := &anyenc.Arena{}
	c := NewCodec()

	// Baseline 1 omits both p and fv on the wire.
	rawV1, err := c.Encode(&crdt.Change{
		Dataset:       "objects",
		ProtoVersion:  1,
		FormatVersion: 1,
		Records: []crdt.RecordChange{{
			Id: "r1", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"any", "name"}, Payload: a.NewString("hi")}},
		}},
	})
	require.NoError(t, err)
	parsedV1, err := anyenc.Parse(rawV1)
	require.NoError(t, err)
	assert.Nil(t, parsedV1.Get(keyProtoVersion))
	assert.Nil(t, parsedV1.Get(keyFormatVersion))
	assert.Nil(t, parsedV1.Get(keyDataVersion))

	decV1, err := c.Decode(rawV1)
	require.NoError(t, err)
	assert.Equal(t, 1, decV1.ProtoVersion)
	assert.Equal(t, 1, decV1.FormatVersion)
	assert.Equal(t, 1, decV1.OriginalFormatVersion)

	// fv >= 2 encodes as numeric NewNumberInt and round-trips.
	rawFV3, err := c.Encode(&crdt.Change{
		Dataset:       "objects",
		FormatVersion: 3,
		DataVersion:   "typeA:short1;typeB:short2",
		Records: []crdt.RecordChange{{
			Id: "r1", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"any", "name"}, Payload: a.NewString("hi")}},
		}},
	})
	require.NoError(t, err)
	parsedFV3, err := anyenc.Parse(rawFV3)
	require.NoError(t, err)
	require.NotNil(t, parsedFV3.Get(keyFormatVersion))
	assert.Equal(t, anyenc.TypeNumber, parsedFV3.Get(keyFormatVersion).Type())
	decFV3, err := c.Decode(rawFV3)
	require.NoError(t, err)
	assert.Equal(t, 1, decFV3.ProtoVersion)
	assert.Equal(t, 3, decFV3.FormatVersion)
	assert.Equal(t, 3, decFV3.OriginalFormatVersion)
	assert.Equal(t, "typeA:short1;typeB:short2", decFV3.DataVersion)

	// p > SupportedProtoVersion returns early with ProtoVersion populated and no error.
	rawP2, err := c.Encode(&crdt.Change{
		Dataset:       "objects",
		ProtoVersion:  2,
		FormatVersion: 5,
	})
	require.NoError(t, err)
	decP2, err := c.Decode(rawP2)
	require.NoError(t, err)
	assert.Equal(t, 2, decP2.ProtoVersion)
	assert.Equal(t, "objects", decP2.Dataset)

	// Malformed p or fv values must fail with ErrInvalidChange.
	badVals := []*anyenc.Value{
		a.NewString("2"),
		a.NewTrue(),
		a.NewNull(),
		a.NewArray(),
		a.NewObject(),
		a.NewNumberInt(0),
		a.NewNumberInt(1),
		a.NewNumberInt(-1),
		a.NewNumberFloat64(2.5),
		a.NewNumberFloat64(math.NaN()),
		a.NewNumberFloat64(math.Inf(1)),
		a.NewNumberFloat64(math.Inf(-1)),
		a.NewNumberFloat64(float64(math.MaxInt32) + 1),
	}
	for _, key := range []string{keyProtoVersion, keyFormatVersion} {
		for i, bad := range badVals {
			root := a.NewObject()
			root.Set(keyDataset, a.NewString("objects"))
			root.Set(key, bad)
			_, derr := c.Decode(root.MarshalTo(nil))
			assert.ErrorIsf(t, derr, crdt.ErrInvalidChange, "key=%s case=%d", key, i)
		}
	}
}

func TestObject_LocalWriteStampsFormatVersion_DropsEncryptedDataType_AndStripsLegacyDataVersion(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "lw.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctrl, err := crdt.NewController(ctx, "obj-enc", db,
		crdt.HandlerReg{
			Name:          "blocks",
			FormatVersion: 2,
			Handler:       crdt.DefaultHandler{},
			Schema:        schema.Dataset{Dynamic: true},
		},
		crdt.HandlerReg{
			Name:          "payloads",
			FormatVersion: 1,
			Handler:       crdt.DefaultHandler{},
			Schema:        schema.Dataset{Dynamic: true},
		},
	)
	require.NoError(t, err)

	signKey, pubKey, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	encTree := &fakePlaintextTree{
		id:         "obj-enc",
		changeType: "object",
		root:       &objecttree.Change{Id: "obj-enc", Identity: pubKey},
	}
	encObj := &Object{
		signKey:        signKey,
		codec:          NewCodec(),
		ctrl:           ctrl,
		spaceId:        "spaceA",
		tree:           encTree,
		plaintextSpecs: map[string]PlaintextSpec{"payloads": {Datasets: map[string]struct{}{"payloads": {}}}},
	}

	a := &anyenc.Arena{}
	// Legacy non-pair DataVersion is stripped, DataType is "" on encrypted tree, and fv=2 is stamped.
	_, err = encObj.LocalWrite(ctx, crdt.Change{
		Dataset:     "blocks",
		DataVersion: "legacy-blocks-v1",
		Records: []crdt.RecordChange{{
			Id: "r1", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"text"}, Payload: a.NewString("hello")}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, encTree.captured, 1)
	assert.True(t, encTree.captured[0].ShouldBeEncrypted)
	assert.Empty(t, encTree.captured[0].DataType)

	dec1, err := NewCodec().Decode(encTree.captured[0].Data)
	require.NoError(t, err)
	assert.Equal(t, 2, dec1.FormatVersion)
	assert.Empty(t, dec1.DataVersion)

	// Runtime schema-ref DataVersion ("typeA:short1") is preserved on the wire.
	_, err = encObj.LocalWrite(ctx, crdt.Change{
		Dataset:     "blocks",
		DataVersion: "typeA:short1",
		Records: []crdt.RecordChange{{
			Id: "r2", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"text"}, Payload: a.NewString("world")}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, encTree.captured, 2)
	dec2, err := NewCodec().Decode(encTree.captured[1].Data)
	require.NoError(t, err)
	assert.Equal(t, "typeA:short1", dec2.DataVersion)

	assert.False(t, isSchemaRefDataVersion("legacy: v1"))
	assert.False(t, isSchemaRefDataVersion(" : "))
	assert.True(t, isSchemaRefDataVersion("typeA:short1;typeB:short2"))

	// Plaintext tree keeps DataType == dataset.
	ptCtrl, err := crdt.NewController(ctx, "obj-pt", db, crdt.HandlerReg{
		Name: "payloads", Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true},
	})
	require.NoError(t, err)
	ptTree := &fakePlaintextTree{
		id:         "obj-pt",
		changeType: "payloads",
		root:       &objecttree.Change{Id: "obj-pt", Identity: pubKey},
	}
	ptObj := &Object{
		signKey:        signKey,
		codec:          NewCodec(),
		ctrl:           ptCtrl,
		spaceId:        "spaceA",
		tree:           ptTree,
		plaintextSpecs: map[string]PlaintextSpec{"payloads": {Datasets: map[string]struct{}{"payloads": {}}}},
	}
	_, err = ptObj.LocalWrite(ctx, crdt.Change{
		Dataset: "payloads",
		Records: []crdt.RecordChange{{
			Id: "p1", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"cid"}, Payload: a.NewString("bafy1")}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, ptTree.captured, 1)
	assert.False(t, ptTree.captured[0].ShouldBeEncrypted)
	assert.Equal(t, "payloads", ptTree.captured[0].DataType)
}

func TestObject_ReplayProtoMarkVsMalformedSkip_SingleAndBatch(t *testing.T) {
	a := &anyenc.Arena{}
	c := NewCodec()

	futureProtoRaw, err := c.Encode(&crdt.Change{
		Dataset:      "blocks",
		ProtoVersion: crdt.SupportedProtoVersion + 1,
	})
	require.NoError(t, err)

	malformedFVRaw := func() []byte {
		root := a.NewObject()
		root.Set(keyDataset, a.NewString("blocks"))
		root.Set(keyFormatVersion, a.NewString("not-a-number"))
		return root.MarshalTo(nil)
	}()

	corruptAnyencRaw := []byte{0xfe, 0xff, 0x01, 0x02}

	t.Run("malformed_envelope_skips_without_uv_mark", func(t *testing.T) {
		o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
		tree.stored = append(tree.stored,
			&objecttree.Change{Id: "ch-bad", OrderId: "a000000001", AddSeq: 1, Data: malformedFVRaw, Identity: tree.root.Identity},
			&objecttree.Change{Id: "ch-ok", OrderId: "a000000002", AddSeq: 2, Data: mustEncode(t, c, setRecord(t, "r1", "name", "ok")), Identity: tree.root.Identity},
		)
		require.NoError(t, o.Update(tree))
		assert.Equal(t, uint64(2), o.ctrl.MaxAddSeq())
		assert.Empty(t, o.ctrl.UpgradeVersions())
		requireRecords(t, o, map[string]string{"r1": "ok"})
	})

	t.Run("future_proto_single_and_corrupt_anyenc_batch_mark_uv_star", func(t *testing.T) {
		o1, tree1 := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
		tree1.stored = append(tree1.stored,
			&objecttree.Change{Id: "ch-p2", OrderId: "a000000001", AddSeq: 1, Data: futureProtoRaw, Identity: tree1.root.Identity},
		)
		require.NoError(t, o1.Update(tree1))
		assert.Equal(t, uint64(1), o1.ctrl.MaxAddSeq())
		assert.Equal(t, map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion}, o1.ctrl.UpgradeVersions())

		o2, tree2 := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
		tree2.stored = append(tree2.stored,
			&objecttree.Change{Id: "ch-unk", OrderId: "a000000001", AddSeq: 1, Data: corruptAnyencRaw, Identity: tree2.root.Identity},
			&objecttree.Change{Id: "ch-ok", OrderId: "a000000002", AddSeq: 2, Data: mustEncode(t, c, setRecord(t, "r1", "name", "ok")), Identity: tree2.root.Identity},
		)
		require.NoError(t, o2.Update(tree2))
		assert.Equal(t, uint64(2), o2.ctrl.MaxAddSeq())
		assert.Equal(t, map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion}, o2.ctrl.UpgradeVersions())
		requireRecords(t, o2, map[string]string{"r1": "ok"})
	})
}

func mustEncode(t *testing.T, c *Codec, ch crdt.Change) []byte {
	t.Helper()
	b, err := c.Encode(&ch)
	require.NoError(t, err)
	return b
}
