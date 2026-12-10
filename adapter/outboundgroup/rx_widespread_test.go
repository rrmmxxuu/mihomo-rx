package outboundgroup

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Lab (global slowdown, rx8): the line of a plan that ended with a0's answer passed on
// read a0 after the commit had kept only the winner and released its candidate:
// "%!s(PANIC=String method: ... nil pointer dereference) ..., 0 attempt(s) failed too".
func TestRXRelayFailedPlanLogLine(t *testing.T) {
	alert := rxServe(t, rxAlertServer)
	part := rxServe(t, func(c net.Conn) {
		if _, err := rxReadRecord(c); err != nil {
			return
		}
		_, _ = c.Write([]byte{0x16, 3, 3, 0, 0x50, 2})
	})
	logs := rxCaptureLogs(t)
	f, _ := rxFbGroup(t, rxRelayOpt, rxLeaf("a", rxTo(part), 100), rxLeaf("b", rxTo(alert), 100))
	c, err := f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	_, err = c.Write(rxClientHello(false, 0))
	require.NoError(t, err)
	_, _ = io.ReadAll(c)
	logs.wait(t, "fb: a closed before reply")
	logs.wait(t, "1 attempt(s) failed too: its answer is passed on, no penalty")
	assert.False(t, logs.has("PANIC"))
	_ = c.Close()
}
