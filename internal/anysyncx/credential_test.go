package anysyncx

import (
	"context"
	"testing"

	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/stretchr/testify/require"
)

// A local-only space is refused before the coordinator is asked, with
// an error callers can tell apart from a coordinator answer.
func TestCredentialProvider_LocalOnly(t *testing.T) {
	localOnly := newLocalOnlySpaces()
	localOnly.mark("space1")
	c := newCredentialProvider(localOnly)
	_, err := c.GetCredential(context.Background(), &spacesyncproto.RawSpaceHeaderWithId{Id: "space1"})
	require.ErrorIs(t, err, ErrSpaceLocalOnly)
}
