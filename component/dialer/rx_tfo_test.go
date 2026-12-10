package dialer

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rxTFOConn is a tfoConn whose dial returns one end of a pipe, after gate (if any) is
// closed; peer is the other end, to observe whether the conn was closed.
func rxTFOConn(gate chan struct{}, entered chan struct{}) (c *tfoConn, peer net.Conn) {
	local, peer := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), DefaultTCPTimeout)
	return &tfoConn{
		dialed: make(chan bool, 1),
		cancel: cancel,
		ctx:    ctx,
		dialFn: func(context.Context, []byte) (net.Conn, error) {
			if entered != nil {
				close(entered)
			}
			if gate != nil {
				<-gate
			}
			return local, nil
		},
	}, peer
}

// rxPeerClosed reports whether the pipe's other end was closed (a read gets EOF rather
// than timing out).
func rxPeerClosed(peer net.Conn) bool {
	_ = peer.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, err := peer.Read(make([]byte, 1))
	return errors.Is(err, io.EOF)
}

// Review 2, item 14: a TFO conn closed while its first write dials (the relay closes a
// losing route) does not publish the late connection: the connection is closed and
// the write reports the close.
func TestRXTFOCloseDuringDial(t *testing.T) {
	gate, entered := make(chan struct{}), make(chan struct{})
	c, peer := rxTFOConn(gate, entered)
	defer peer.Close()
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		n, err := c.Write([]byte("hello"))
		done <- result{n, err}
	}()
	<-entered
	require.NoError(t, c.Close())
	close(gate)
	r := <-done
	assert.Error(t, r.err, "the write after close succeeded")
	assert.Equal(t, 0, r.n)
	assert.True(t, rxPeerClosed(peer), "the late connection was left open")
	assert.Nil(t, c.Upstream())
}

// Close and the first write's publication race freely: whichever comes first, the
// underlying connection ends closed (and -race sees no unsynchronised access).
func TestRXTFOCloseRacesPublish(t *testing.T) {
	for i := 0; i < 200; i++ {
		c, peer := rxTFOConn(nil, nil)
		var dialed atomic.Bool // a Close before the write means no connection at all
		dial := c.dialFn
		c.dialFn = func(ctx context.Context, b []byte) (net.Conn, error) {
			dialed.Store(true)
			return dial(ctx, b)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = c.Write([]byte("x"))
		}()
		go func() {
			defer wg.Done()
			_ = c.Close()
		}()
		wg.Wait()
		_ = c.LocalAddr()
		_ = c.NeedHandshake()
		if dialed.Load() && !rxPeerClosed(peer) {
			_ = peer.Close()
			t.Fatalf("round %d: the connection outlived Close", i)
		}
		_ = peer.Close()
	}
}

// Negative control: without a Close the published connection stays open and usable.
func TestRXTFOWriteWithoutClose(t *testing.T) {
	c, peer := rxTFOConn(nil, nil)
	defer peer.Close()
	n, err := c.Write([]byte("x"))
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.NotNil(t, c.Upstream())
	assert.False(t, c.NeedHandshake())
	_ = peer.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, err = peer.Read(make([]byte, 1))
	assert.ErrorIs(t, err, os.ErrDeadlineExceeded, "the open connection's peer reads nothing")
	require.NoError(t, c.Close())
	assert.True(t, rxPeerClosed(peer))
}
