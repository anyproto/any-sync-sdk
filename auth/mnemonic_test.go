package auth

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/recordverifier"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/util/crypto"
)

// DeriveAccount yields the identity key any-sync's full DeriveKeys
// derives, and the id AccountId reports.
func TestDeriveAccount_MatchesDeriveKeys(t *testing.T) {
	m, err := GenerateMnemonic()
	if err != nil {
		t.Fatal(err)
	}
	for _, index := range []uint32{0, 1, 7} {
		id, got, err := DeriveAccount(m, index)
		if err != nil {
			t.Fatalf("index %d: %v", index, err)
		}
		wantId, err := AccountId(m, index)
		if err != nil {
			t.Fatal(err)
		}
		if id != wantId {
			t.Fatalf("index %d: id %q, AccountId %q", index, id, wantId)
		}
		res, err := crypto.Mnemonic(m).DeriveKeys(index)
		if err != nil {
			t.Fatal(err)
		}
		want, err := res.Identity.Raw()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("index %d: identity key differs from DeriveKeys", index)
		}
	}
	if _, _, err := DeriveAccount("not a valid phrase", 0); !errors.Is(err, ErrInvalidMnemonic) {
		t.Fatalf("expected ErrInvalidMnemonic, got %v", err)
	}
}

// The provider derives once; a caller scribbling over the returned key
// does not change what the next call returns.
func TestMnemonicProvider_AccountKeyIsACopy(t *testing.T) {
	m, err := GenerateMnemonic()
	if err != nil {
		t.Fatal(err)
	}
	dev, err := GenerateDeviceKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewMnemonicProvider(MnemonicConfig{Mnemonic: m, Index: DefaultAccountIndex, DeviceKey: dev})
	if err != nil {
		t.Fatal(err)
	}
	_, want, err := DeriveAccount(m, DefaultAccountIndex)
	if err != nil {
		t.Fatal(err)
	}
	first, err := p.AccountKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	clear(first)
	second, err := p.AccountKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(second, want) {
		t.Fatal("AccountKey changed after the caller cleared a returned key")
	}
}

// A key provider serves the keys it was built with and refuses a
// missing one.
func TestNewKeyProvider(t *testing.T) {
	m, err := GenerateMnemonic()
	if err != nil {
		t.Fatal(err)
	}
	_, acc, err := DeriveAccount(m, DefaultAccountIndex)
	if err != nil {
		t.Fatal(err)
	}
	dev, err := GenerateDeviceKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewKeyProvider(KeyConfig{AccountKey: acc, DeviceKey: dev})
	if err != nil {
		t.Fatal(err)
	}
	gotAcc, _ := p.AccountKey(context.Background())
	gotDev, _ := p.DeviceKey(context.Background())
	if !bytes.Equal(gotAcc, acc) || !bytes.Equal(gotDev, dev) {
		t.Fatal("key provider returned other keys than it was built with")
	}
	if _, err := NewKeyProvider(KeyConfig{DeviceKey: dev}); err == nil {
		t.Fatal("no account key: want an error")
	}
	if _, err := NewKeyProvider(KeyConfig{AccountKey: acc}); err == nil {
		t.Fatal("no device key: want an error")
	}

	// Reject 32-byte seeds and other bad key lengths; accept 96-byte legacy
	// keys (seed || pub || pub) and reject 96-byte keys with mismatched suffix.
	_, err = NewKeyProvider(KeyConfig{AccountKey: acc[:ed25519.SeedSize], DeviceKey: dev})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AccountFromSeed")
	_, err = NewKeyProvider(KeyConfig{AccountKey: acc, DeviceKey: dev[:ed25519.SeedSize]})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "AccountFromSeed")

	extAcc := slices.Concat(acc, acc[ed25519.SeedSize:])
	extDev := slices.Concat(dev, dev[ed25519.SeedSize:])
	pExt, err := NewKeyProvider(KeyConfig{AccountKey: extAcc, DeviceKey: extDev})
	require.NoError(t, err)
	gotExt, err := pExt.AccountKey(context.Background())
	require.NoError(t, err)
	assert.Equal(t, extAcc, gotExt)

	badExt := make([]byte, 96)
	copy(badExt, acc)
	_, err = NewKeyProvider(KeyConfig{AccountKey: badExt, DeviceKey: dev})
	require.Error(t, err)
	badExtDev := make([]byte, 96)
	copy(badExtDev, dev)
	_, err = NewKeyProvider(KeyConfig{AccountKey: acc, DeviceKey: badExtDev})
	require.Error(t, err)

	ok := make([]byte, ed25519.PrivateKeySize)
	for n := range 131 {
		wantOK := n == 64 || n == 96
		_, err := NewKeyProvider(KeyConfig{AccountKey: make([]byte, n), DeviceKey: ok})
		assert.Equal(t, wantOK, err == nil, "account len %d", n)
		_, err = NewKeyProvider(KeyConfig{AccountKey: ok, DeviceKey: make([]byte, n)})
		assert.Equal(t, wantOK, err == nil, "device len %d", n)
	}
}

func TestAccountFromSeed_MatchesDeriveAccountAndDerivedACL(t *testing.T) {
	m, err := GenerateMnemonic()
	require.NoError(t, err)

	peerPriv, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	masterPriv, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	for _, index := range []uint32{0, 1, 7} {
		wantId, wantKey, err := DeriveAccount(m, index)
		require.NoError(t, err)
		require.Len(t, wantKey, ed25519.PrivateKeySize)

		gotId, gotKey, err := AccountFromSeed(wantKey[:ed25519.SeedSize])
		require.NoError(t, err)
		assert.Equal(t, wantId, gotId)
		assert.Equal(t, wantKey, gotKey)

		// Pin expansion against a real any-sync derived space ACL (SLIP-21 read key).
		wantPriv, err := crypto.UnmarshalEd25519PrivateKey(wantKey)
		require.NoError(t, err)
		gotPriv, err := crypto.UnmarshalEd25519PrivateKey(gotKey)
		require.NoError(t, err)

		derivedPayload, err := spacepayloads.StoragePayloadForSpaceDeriveV1(spacepayloads.SpaceDerivePayload{
			SigningKey:   wantPriv,
			MasterKey:    masterPriv,
			SpaceType:    "derived.space",
			SpacePayload: []byte("auth-seed-test"),
		})
		require.NoError(t, err)

		st1, err := list.NewInMemoryStorage(derivedPayload.AclWithId.Id, []*consensusproto.RawRecordWithId{derivedPayload.AclWithId})
		require.NoError(t, err)
		acl1, err := list.BuildAclListWithIdentity(accountdata.New(peerPriv, wantPriv), st1, recordverifier.NewValidateFull())
		require.NoError(t, err)
		rk1, err := acl1.AclState().CurrentReadKey()
		require.NoError(t, err)
		rk1Raw, err := rk1.Raw()
		require.NoError(t, err)

		st2, err := list.NewInMemoryStorage(derivedPayload.AclWithId.Id, []*consensusproto.RawRecordWithId{derivedPayload.AclWithId})
		require.NoError(t, err)
		acl2, err := list.BuildAclListWithIdentity(accountdata.New(peerPriv, gotPriv), st2, recordverifier.NewValidateFull())
		require.NoError(t, err)
		rk2, err := acl2.AclState().CurrentReadKey()
		require.NoError(t, err)
		rk2Raw, err := rk2.Raw()
		require.NoError(t, err)

		assert.Equal(t, rk1Raw, rk2Raw)
	}

	for _, badLen := range []int{0, 16, 31, 33, 64} {
		_, _, err := AccountFromSeed(make([]byte, badLen))
		require.ErrorIs(t, err, ErrInvalidAccountSeed)
	}
}
