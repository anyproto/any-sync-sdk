package anysyncx

import (
	"context"
	"testing"
	"time"

	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// inboundPeer stands for the connection a LAN device opened to us.
type inboundPeer struct {
	peer.Peer
	id     string
	closed chan struct{}
}

func (p *inboundPeer) Id() string { return p.id }
func (p *inboundPeer) Context() context.Context {
	return peer.CtxWithPeerId(context.Background(), p.id)
}
func (p *inboundPeer) IsClosed() bool                       { return false }
func (p *inboundPeer) CloseChan() <-chan struct{}           { return p.closed }
func (p *inboundPeer) Close() error                         { return nil }
func (p *inboundPeer) TryClose(time.Duration) (bool, error) { return false, nil }

// Two LAN devices can hold a connection each way. The outbound one stays
// usable, and a wake without a flush keeps its stream.
func TestWake_KeepsStreamWhenPeerAlsoConnectedToUs(t *testing.T) {
	ctx := context.Background()
	for _, inbound := range []bool{false, true} {
		name := "outbound only"
		if inbound {
			name = "outbound and inbound"
		}
		t.Run(name, func(t *testing.T) {
			cluster := startLocalCluster(t, 3)
			a := newClusterApp(t, cluster)
			id := cluster.coord.peerId // reachable, and not a sync node
			outbound, err := a.Pool().Get(ctx, id)
			require.NoError(t, err)
			st, tags, size, err := a.stream.OpenStream(peer.CtxWithPeerId(ctx, id), outbound)
			require.NoError(t, err)
			require.NoError(t, a.streamPool.AddStream(st, size, tags...))
			if inbound {
				require.NoError(t, a.Pool().(interface {
					AddPeer(context.Context, peer.Peer) error
				}).AddPeer(ctx, &inboundPeer{id: id, closed: make(chan struct{})}))
			}

			_, _, _, err = a.stream.OpenStream(peer.CtxWithPeerId(ctx, id), outbound)
			assert.NoError(t, err, "a live connection must accept a stream")

			a.WakeReconnect()
			time.Sleep(300 * time.Millisecond)
			assert.NoError(t, st.Context().Err(), "a wake without a flush closed a healthy stream")
			assert.False(t, outbound.IsClosed(), "the outbound connection itself stays open")
		})
	}
}
