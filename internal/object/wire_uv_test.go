package object

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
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

	// p == SupportedProtoVersion (2) round-trips full payload and FormatVersion.
	rawP2, err := c.Encode(&crdt.Change{
		Dataset:       "objects",
		ProtoVersion:  crdt.SupportedProtoVersion,
		FormatVersion: 5,
	})
	require.NoError(t, err)
	parsedP2, err := anyenc.Parse(rawP2)
	require.NoError(t, err)
	assert.Equal(t, crdt.SupportedProtoVersion, parsedP2.GetInt(keyProtoVersion))
	decP2, err := c.Decode(rawP2)
	require.NoError(t, err)
	assert.Equal(t, crdt.SupportedProtoVersion, decP2.ProtoVersion)
	assert.Equal(t, 5, decP2.FormatVersion)
	assert.Equal(t, "objects", decP2.Dataset)

	// p > SupportedProtoVersion returns early with ProtoVersion populated and no error.
	rawNextP, err := c.Encode(&crdt.Change{
		Dataset:       "objects",
		ProtoVersion:  crdt.SupportedProtoVersion + 1,
		FormatVersion: 5,
	})
	require.NoError(t, err)
	decNextP, err := c.Decode(rawNextP)
	require.NoError(t, err)
	assert.Equal(t, crdt.SupportedProtoVersion+1, decNextP.ProtoVersion)
	assert.Equal(t, "objects", decNextP.Dataset)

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
		crdt.HandlerReg{
			Name:                "crdtVersion",
			Handler:             crdt.DefaultHandler{},
			Schema:              schema.Dataset{Dynamic: true},
			PreserveDataVersion: true,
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
	assert.Equal(t, crdt.SupportedProtoVersion, dec1.ProtoVersion)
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

	// Barrier dataset with PreserveDataVersion keeps non-schema-ref "v" on the wire for pre-v3 peers.
	_, err = encObj.LocalWrite(ctx, crdt.Change{
		Dataset:     "crdtVersion",
		DataVersion: "crdtVersionHandler-v1",
		Records: []crdt.RecordChange{{
			Id: "crdtVersion", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"version"}, Payload: a.NewNumberInt(3)}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, encTree.captured, 3)
	parsedBarrier, err := anyenc.Parse(encTree.captured[2].Data)
	require.NoError(t, err)
	assert.Equal(t, "crdtVersionHandler-v1", parsedBarrier.GetString(keyDataVersion))
	assert.Nil(t, parsedBarrier.Get(keyProtoVersion))
	assert.Nil(t, parsedBarrier.Get(keyFormatVersion))
	decBarrier, err := NewCodec().Decode(encTree.captured[2].Data)
	require.NoError(t, err)
	assert.Equal(t, "crdtVersionHandler-v1", decBarrier.DataVersion)
	assert.Equal(t, 1, decBarrier.FormatVersion)
	assert.Equal(t, 1, decBarrier.ProtoVersion)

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

	t.Run("future_proto_marks_uv_star_while_corrupt_anyenc_skips_without_mark", func(t *testing.T) {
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
		assert.Empty(t, o2.ctrl.UpgradeVersions())
		requireRecords(t, o2, map[string]string{"r1": "ok"})
	})
}

func mustEncode(t *testing.T, c *Codec, ch crdt.Change) []byte {
	t.Helper()
	b, err := c.Encode(&ch)
	require.NoError(t, err)
	return b
}

func TestObject_ProtoMarksDrainAndNormalizerPaths(t *testing.T) {
	ctx := context.Background()

	t.Run("local_write_strips_second_colon_labels", func(t *testing.T) {
		for label, keep := range map[string]bool{"typeA:short1": true, "app:v1:beta": false, "typeA:s1;app:v1:beta": false} {
			o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
			ch := setRecord(t, "r1", "name", "x")
			ch.DataVersion = label
			_, err := o.LocalWrite(t.Context(), ch)
			require.NoError(t, err)
			dec, err := NewCodec().Decode(tree.stored[len(tree.stored)-1].Data)
			require.NoError(t, err)
			if keep {
				assert.Equal(t, label, dec.DataVersion)
			} else {
				assert.Empty(t, dec.DataVersion, "label %q", label)
			}
		}
	})

	t.Run("single_unparseable_and_batch_future_proto_with_bad_fv_mark", func(t *testing.T) {
		o1, tree1 := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
		tree1.stored = append(tree1.stored, &objecttree.Change{
			Id: "ch-bad", OrderId: "a000000001", AddSeq: 1,
			Data: []byte{0xfe, 0xff, 0x01, 0x02}, Identity: tree1.root.Identity,
		})
		require.NoError(t, o1.Update(tree1))
		assert.Equal(t, uint64(1), o1.ctrl.MaxAddSeq())
		assert.Empty(t, o1.ctrl.UpgradeVersions())

		a := &anyenc.Arena{}
		root := a.NewObject()
		root.Set(keyProtoVersion, a.NewNumberInt(crdt.SupportedProtoVersion+1))
		root.Set(keyDataset, a.NewString("blocks"))
		root.Set(keyFormatVersion, a.NewString("2.0"))
		rawFutureBadFV := root.MarshalTo(nil)
		dec, err := NewCodec().Decode(rawFutureBadFV)
		require.NoError(t, err)
		assert.Equal(t, crdt.SupportedProtoVersion+1, dec.ProtoVersion)

		for _, count := range []int{1, 2} {
			o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
			tree.stored = append(tree.stored, &objecttree.Change{
				Id: "ch-p2", OrderId: "a000000001", AddSeq: 1, Data: rawFutureBadFV, Identity: tree.root.Identity,
			})
			if count == 2 {
				tree.stored = append(tree.stored, &objecttree.Change{
					Id: "ch-ok", OrderId: "a000000002", AddSeq: 2,
					Data: mustEncode(t, NewCodec(), setRecord(t, "r1", "name", "ok")), Identity: tree.root.Identity,
				})
			}
			require.NoError(t, o.Update(tree))
			assert.Equal(t, map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion}, o.ctrl.UpgradeVersions())
		}
	})

	t.Run("drain_proto_marks_vs_invalid_or_unclaimed", func(t *testing.T) {
		a := &anyenc.Arena{}
		newer := func(v string) crdt.Change {
			return crdt.Change{
				ObjectId: "obj-lw", Dataset: "blocks", VersionId: crdt.VersionId(v), ChangeId: "c" + v,
				ProtoVersion: crdt.SupportedProtoVersion + 1,
			}
		}
		invalid := func(v string) crdt.Change {
			return crdt.Change{
				ObjectId: "obj-lw", Dataset: "blocks", VersionId: crdt.VersionId(v), ChangeId: "c" + v,
				Records: []crdt.RecordChange{{Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"k"}, Payload: a.NewString("x")}}}},
			}
		}
		claim := func(ok bool) func(context.Context) (bool, error) {
			return func(context.Context) (bool, error) { return ok, nil }
		}
		cases := []struct {
			name  string
			items []ClaimedChange
			want  map[string]int
		}{
			{"single_newer", []ClaimedChange{{Change: newer("v1"), ClaimInTx: claim(true)}}, map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion}},
			{"chunk_newer", []ClaimedChange{{Change: newer("v1"), ClaimInTx: claim(true)}, {Change: newer("v2"), ClaimInTx: claim(true)}}, map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion}},
			{"single_invalid", []ClaimedChange{{Change: invalid("v1"), ClaimInTx: claim(true)}}, nil},
			{"chunk_unclaimed", []ClaimedChange{{Change: newer("v1"), ClaimInTx: claim(false)}, {Change: newer("v2"), ClaimInTx: claim(false)}}, nil},
		}
		for _, tc := range cases {
			o, _ := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
			_, err := o.ApplyClaimedBatch(t.Context(), tc.items)
			require.NoError(t, err, tc.name)
			assert.Equal(t, tc.want, o.ctrl.UpgradeVersions(), tc.name)
		}
	})

	t.Run("route_and_format_across_all_apply_paths", func(t *testing.T) {
		db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "paths.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		normCalls := 0
		normFn := func(ch *crdt.Change) (crdt.Change, bool) {
			normCalls++
			out := *ch
			out.Records = append([]crdt.RecordChange(nil), ch.Records...)
			for i := range out.Records {
				ops := append([]crdt.Op(nil), out.Records[i].Ops...)
				for j := range ops {
					if len(ops[j].Path) == 1 && ops[j].Path[0] == "legacy" {
						ops[j].Path = []string{"name"}
					}
				}
				out.Records[i].Ops = ops
			}
			return out, true
		}
		newCtrl := func() *crdt.Controller {
			ctrl, cerr := crdt.NewController(ctx, "obj-p", db, crdt.HandlerReg{
				Name: "blocks", FormatVersion: 2, Handler: crdt.DefaultHandler{}, NormalizeChange: normFn,
				Schema: schema.Dataset{Fields: []schema.Field{
					{Id: "name", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
					{Id: "legacy", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
					{Id: "pin", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeLocal},
					{Id: "acct", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeAccount},
				}},
			})
			require.NoError(t, cerr)
			ctrl.SetSpaceId("space-p")
			return ctrl
		}
		priv, _, err := crypto.GenerateRandomEd25519KeyPair()
		require.NoError(t, err)
		_, rootPub, err := crypto.GenerateRandomEd25519KeyPair()
		require.NoError(t, err)
		tree := &fakeLocalWriteTree{
			id: "obj-p", root: &objecttree.Change{Id: "root-id", Identity: rootPub, Timestamp: 1700000000},
			changes: map[string]*objecttree.Change{}, nextId: "lw-1", nextOrd: "z000000001", nextSeq: 100,
		}
		var eventPaths []string
		o := &Object{signKey: priv, codec: NewCodec(), ctrl: newCtrl(), spaceId: "space-p", tree: tree}
		o.afterApply = func(_ context.Context, _ *Object, ch *crdt.Change, _ *crdt.ApplyResult) {
			for _, rc := range ch.Records {
				for _, op := range rc.Ops {
					if len(op.Path) > 0 {
						eventPaths = append(eventPaths, op.Path[0])
					}
				}
			}
		}
		a := &anyenc.Arena{}
		_, err = o.LocalWrite(ctx, crdt.Change{Dataset: "blocks", Records: []crdt.RecordChange{{
			Id: "lw", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"name"}, Payload: a.NewString("x")}},
		}}})
		require.NoError(t, err)
		assert.Equal(t, 0, normCalls)

		mkLegacy := func(id, val string) []byte {
			b, berr := NewCodec().Encode(&crdt.Change{Dataset: "blocks", FormatVersion: 1, Records: []crdt.RecordChange{{
				Id: id, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"legacy"}, Payload: a.NewString(val)}},
			}}})
			require.NoError(t, berr)
			return b
		}
		eventPaths = nil
		tree.stored = append(tree.stored, &objecttree.Change{
			Id: "in-1", OrderId: "a000000101", AddSeq: 101, Data: mkLegacy("r1", "v1"), Identity: rootPub,
		})
		require.NoError(t, o.Update(tree))
		assert.Equal(t, 1, normCalls)
		assert.Equal(t, []string{"name"}, eventPaths)

		normCalls = 0
		for i, id := range []string{"in-2", "in-3"} {
			seq := uint64(102 + i)
			tree.stored = append(tree.stored, &objecttree.Change{
				Id: id, OrderId: fmt.Sprintf("a%09d", seq), AddSeq: seq, Data: mkLegacy(id, "v"), Identity: rootPub,
			})
		}
		require.NoError(t, o.Update(tree))
		assert.Equal(t, 2, normCalls)

		normCalls = 0
		_, err = o.LocalSet(ctx, crdt.Change{Dataset: "blocks", Records: []crdt.RecordChange{{
			Id: "r1", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"pin"}, Payload: a.NewString("p")}},
		}}})
		require.NoError(t, err)
		_, err = o.InjectedSet(ctx, crdt.Change{Dataset: "blocks", VersionId: "acct-1", Records: []crdt.RecordChange{{
			Id: "r1", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"acct"}, Payload: a.NewString("q")}},
		}}})
		require.NoError(t, err)
		assert.Equal(t, 0, normCalls)

		normCalls = 0
		for i, id := range []string{"pk-1", "pk-2"} {
			dec, derr := NewCodec().Decode(mkLegacy("p"+id, "pv"))
			require.NoError(t, derr)
			dec.ObjectId, dec.ChangeId, dec.VersionId = "obj-p", id, crdt.VersionId(fmt.Sprintf("b%09d", i))
			if i == 0 {
				require.NoError(t, o.ApplyClaimed(ctx, dec, nil))
			} else {
				_, berr := o.ApplyClaimedBatch(ctx, []ClaimedChange{{Change: dec}})
				require.NoError(t, berr)
			}
		}
		assert.Equal(t, 2, normCalls)

		normCalls = 0
		o2 := &Object{signKey: priv, codec: NewCodec(), ctrl: newCtrl(), spaceId: "space-p", tree: tree}
		require.NoError(t, o2.ctrl.ResetForReindexWith(ctx, nil, crdt.ReindexRewind{}))
		require.NoError(t, o2.ctrl.MarkReindexWiped(ctx))
		require.NoError(t, o2.ColdRestore(ctx))
		assert.Equal(t, 3, normCalls)
	})

	t.Run("settings_tree_payload_skips_without_uv_mark_single_and_batch", func(t *testing.T) {
		deleteRaw, err := (&spacesyncproto.SettingsData{
			Content: []*spacesyncproto.SpaceSettingsContent{{
				Value: &spacesyncproto.SpaceSettingsContent_ObjectDelete{
					ObjectDelete: &spacesyncproto.ObjectDelete{Id: "bafyreigdeletedobjectidplaceholder000000000000000000000000000"},
				},
			}},
		}).MarshalVT()
		require.NoError(t, err)
		snapshotRaw, err := (&spacesyncproto.SettingsData{
			Snapshot: &spacesyncproto.SpaceSettingsSnapshot{
				DeletedIds: []string{"bafyreigdeletedobjectidplaceholder000000000000000000000000000"},
			},
		}).MarshalVT()
		require.NoError(t, err)

		for _, settingsRaw := range [][]byte{deleteRaw, snapshotRaw} {
			_, derr := NewCodec().Decode(settingsRaw)
			require.Error(t, derr)

			// Single-change replay.
			o1, tree1 := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
			tree1.stored = append(tree1.stored, &objecttree.Change{
				Id: "ch-set-1", OrderId: "a000000001", AddSeq: 1, Data: settingsRaw, Identity: tree1.root.Identity,
			})
			require.NoError(t, o1.Update(tree1))
			assert.Equal(t, uint64(1), o1.ctrl.MaxAddSeq())
			assert.Empty(t, o1.ctrl.UpgradeVersions())
			assert.Empty(t, o1.ctrl.UnsatisfiedUpgradeMarks())

			// Batch replay alongside normal CRDT changes (leading and trailing settings records).
			o2, tree2 := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
			c := NewCodec()
			tree2.stored = append(tree2.stored,
				&objecttree.Change{Id: "ch-set-1", OrderId: "a000000001", AddSeq: 1, Data: settingsRaw, Identity: tree2.root.Identity},
				&objecttree.Change{Id: "ch-ok-2", OrderId: "a000000002", AddSeq: 2, Data: mustEncode(t, c, setRecord(t, "r1", "name", "ok")), Identity: tree2.root.Identity},
				&objecttree.Change{Id: "ch-set-3", OrderId: "a000000003", AddSeq: 3, Data: settingsRaw, Identity: tree2.root.Identity},
			)
			require.NoError(t, o2.Update(tree2))
			assert.Equal(t, uint64(3), o2.ctrl.MaxAddSeq())
			assert.Empty(t, o2.ctrl.UpgradeVersions())
			assert.Empty(t, o2.ctrl.UnsatisfiedUpgradeMarks())
			requireRecords(t, o2, map[string]string{"r1": "ok"})
		}
	})
}
