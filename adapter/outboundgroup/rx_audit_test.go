package outboundgroup

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Regression tests from the audit of 23bcee9c and 0f18ebd2 (§15, §16). The audit's
// tests asserted the faulty behaviour; these assert the fixed one.

// rxAuditRead answers reads from a script: each step's bytes and error, then EOF.
type rxAuditRead struct {
	net.Conn
	steps []rxAuditStep
	reads int
}

type rxAuditStep struct {
	data []byte
	err  error
}

func (c *rxAuditRead) Read(p []byte) (int, error) {
	c.reads++
	if c.reads > len(c.steps) {
		return 0, io.EOF
	}
	st := c.steps[c.reads-1]
	return copy(p, st.data), st.err
}

// Item 1: what follows a ServerHello must be a plausible record; the buffer full, the
// verdict does not depend on how EOF is delivered.
func TestRXAuditFollowupFraming(t *testing.T) {
	hello := rxTaggedServerHello(0xaa)
	for _, tc := range []struct {
		name string
		next []byte
		want rxReplyVerdict
	}{
		{"non-TLS", []byte("HTTP/"), rxReplyInvalid},
		{"non-TLS, its first byte", []byte("H"), rxReplyInvalid},
		{"record too long", []byte{0x17, 3, 3, 0xff, 0xff}, rxReplyInvalid},
		{"record just too long", []byte{0x17, 3, 3, 0x41, 0x01}, rxReplyInvalid},
		{"record of the longest length", []byte{0x17, 3, 3, 0x41, 0x00}, rxReplyValid},
		{"a zero-length record", []byte{0x17, 3, 3, 0, 0}, rxReplyInvalid},
		{"content type 24", []byte{0x18, 3, 3, 0, 1}, rxReplyInvalid},
		{"version 3.5", []byte{0x17, 3, 5, 0, 1}, rxReplyInvalid},
		{"version 2.x", []byte{0x17, 2}, rxReplyInvalid},
		{"an alert", []byte{0x15, 3, 3, 0, 2}, rxReplyValid},
		{"a plausible part of a header", []byte{0x14, 3, 3}, rxReplyHello},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, rxJudgeReply(append(append([]byte(nil), hello...), tc.next...)))
		})
	}

	// a ServerHello in one-byte records that ends exactly at the buffer's end: nothing
	// after it can be judged, no win
	ext := make([]byte, 2690)
	binary.BigEndian.PutUint16(ext[:2], 0xffa5)
	binary.BigEndian.PutUint16(ext[2:4], uint16(len(ext)-4))
	all := rxHandshakeRecords(rxHSServerHello, rxServerHelloBody(ext), 1)
	tail := len(all) - 5*6
	bare := append([]byte(nil), all[:tail]...)
	bare = append(bare, rxTLSHandshake, 3, 3, 0, 5)
	for i := tail + 5; i < len(all); i += 6 {
		bare = append(bare, all[i])
	}
	require.Len(t, bare, rxReplyReadSize)
	require.Equal(t, rxReplyHello, rxJudgeReply(bare))
	got, v, err := rxReadReply(&rxAuditRead{steps: []rxAuditStep{{bare, nil}}}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, bare, got)
	require.Equal(t, rxReplyInvalid, v, "a bare ServerHello filling the buffer is no win")

	// a ServerHello whose record goes on past the buffer
	withTail := append([]byte(nil), rxTaggedServerHello(0xaa)...)
	binary.BigEndian.PutUint16(withTail[3:5], 16384)
	withTail = append(withTail, make([]byte, rxReplyReadSize-len(withTail))...)
	withTail[47] = 0x0b
	require.Equal(t, rxReplyHello, rxJudgeReply(withTail))
	for _, tc := range []struct {
		name  string
		steps []rxAuditStep
	}{
		{"EOF with the bytes", []rxAuditStep{{withTail, io.EOF}}},
		{"EOF in the next read", []rxAuditStep{{withTail, nil}}},
	} {
		got, v, err = rxReadReply(&rxAuditRead{steps: tc.steps}, nil, nil)
		require.ErrorIs(t, err, io.EOF, tc.name)
		assert.Equal(t, rxReplyHello, v, "%s: a failure (the record ended early)", tc.name)
		assert.Equal(t, withTail, got, tc.name)
	}
	got, v, err = rxReadReply(&rxAuditRead{steps: []rxAuditStep{{withTail, nil}, {[]byte{7, 8}, nil}}}, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, rxReplyValid, v, "more of the record past the buffer: a win")
	assert.Equal(t, append(append([]byte(nil), withTail...), 7), got, "the deciding byte is kept")
}

// Item 2: a confirm measures the member's current choice when its url-test chose again
// since the verification.
func TestRXAuditConfirmStaleSelection(t *testing.T) {
	l1, l2 := rxLeaf("l1", rxRefused, 0), rxLeaf("l2", rxRefused, 0)
	inner, m := rxInner(t, "m", l1, l2)
	other := rxLeaf("other", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m, other).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("l1", 0, "l2", 80, "other", 80)
	e.cue(m, nil)
	pending := e.member(m).confirm
	require.NotNil(t, pending)
	require.Len(t, pending.paths, 1)
	require.Equal(t, l1, pending.paths[0].leaf)
	sel := inner.rxSelGen()
	l2.add(80)
	inner.fastSingle.Reset()
	e.pr.reset()
	e.pr.set("l1", 0, "l2", 80, "other", 80)
	e.confirm()
	require.Greater(t, inner.rxSelGen(), sel)
	require.Equal(t, l2, inner.rxFirstLeaf())
	assert.Equal(t, []string{"l2"}, e.pr.callList(), "the current choice, not the frozen path")
	st := e.member(m)
	assert.Equal(t, rxGood, st.state, "a transient on its current node")
	logs.wait(t, "fb: m transient, not degraded")

	// the current node failing too: degraded
	k1, k2 := rxLeaf("k1", rxRefused, 0), rxLeaf("k2", rxRefused, 0)
	inner2, m2 := rxInner(t, "m2", k1, k2)
	other2 := rxLeaf("other2", rxRefused, 100)
	e2 := newRXDeg(t, rxDegOpt, m2, other2).gate()
	e2.pr.set("k1", 0, "k2", 0, "other2", 80)
	e2.cue(m2, nil)
	require.NotNil(t, e2.member(m2).confirm)
	k2.add(80)
	inner2.fastSingle.Reset()
	e2.confirm()
	assert.Contains(t, e2.pr.callList(), "k2")
	assert.Equal(t, rxDegraded, e2.member(m2).state)
}

// Item 3: a cue that came while the confirm waited is taken up when the confirm ends
// without a degrade: the member is verified again at once and ends in a defined state.
func TestRXAuditConfirmDroppedCue(t *testing.T) {
	m, other := rxLeaf("m", rxRefused, 100), rxLeaf("other", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m, other).gate()
	logs := rxCaptureFresh(t)
	e.pr.set("m", 0, "other", 80)
	e.s.memberProof(m, "a.example", "", other)
	e.s.memberCue(m, "a.example", other)
	e.cue(m, nil)
	require.NotNil(t, e.member(m).confirm)
	e.clk.Add(3 * time.Second)
	e.s.memberCue(m, "b.example", other) // two targets: a cue, while the confirm waits
	e.s.memberProof(m, "b.example", "", other)
	e.pr.reset()
	e.pr.set("m", 80)
	e.confirm()
	e.waitVerify() // the cue's verification
	e.s.wg.Wait()
	st := e.member(m)
	assert.Equal(t, []string{"m", "m"}, e.pr.callList(), "the confirm, then the held cue's verification")
	assert.Equal(t, rxGood, st.state, "the verification passed: refuted, Good")
	assert.False(t, st.verifying)
	assert.Nil(t, st.confirm)
	assert.False(t, st.refutedAt.IsZero())
	assert.Empty(t, st.heldCue)
	assert.True(t, rxAvoided(e.s, m, "b.example"), "the relay's proof stands")
	logs.wait(t, "fb: m failed for 2 targets while its confirm waited: verifying")

	// no cue while it waited: nothing more is measured
	m3, other3 := rxLeaf("m3", rxRefused, 100), rxLeaf("other3", rxRefused, 100)
	e3 := newRXDeg(t, rxDegOpt, m3, other3).gate()
	e3.pr.set("m3", 0, "other3", 80)
	e3.cue(m3, nil)
	e3.pr.reset()
	e3.pr.set("m3", 80)
	e3.confirm()
	e3.s.wg.Wait()
	assert.Equal(t, []string{"m3"}, e3.pr.callList())
	assert.Equal(t, rxGood, e3.member(m3).state)
}

// The audit's control: a win split over reads, the follow-up header in two pieces, its
// body 400 ms later: the first route wins, every byte in order.
func TestRXAuditWinningReplyAndDeadline(t *testing.T) {
	hello := rxHandshakeRecords(rxHSServerHello, rxServerHelloBody(nil), 3)
	other := rxFlightOf(rxTaggedServerHello(0xbb))
	header := rxAppRecord[:5]
	body := rxAppRecord[5:]
	s, _, _ := rxTwoRoutes(t, true, rxProdTiming, rxScript(
		rxPiece{0, hello[:len(hello)-1]},
		rxPiece{10 * time.Millisecond, hello[len(hello)-1:]},
		rxPiece{10 * time.Millisecond, header[:4]},
		rxPiece{10 * time.Millisecond, header[4:]},
		rxPiece{400 * time.Millisecond, body},
	), rxScript(rxPiece{0, other}))
	c, err := s.f.DialContext(context.Background(), rxMeta(t))
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err = c.Write(rxClientHello(false, 0))
	require.NoError(t, err)
	want := append(append([]byte(nil), hello...), rxAppRecord...)
	got := make([]byte, len(want))
	for i := range got {
		_, err = io.ReadFull(c, got[i:i+1])
		require.NoError(t, err)
	}
	require.Equal(t, want, got)
	require.Equal(t, "first", c.Chains()[0])
}

// rxAuditDeadlineConn holds the third read-deadline change (the commit's witness
// deadline) until a read timed out on the one before (the stall budget's).
type rxAuditDeadlineConn struct {
	C.Conn
	sets       int
	oldTimeout chan struct{}
}

func (c *rxAuditDeadlineConn) SetReadDeadline(t time.Time) error {
	c.sets++
	if c.sets == 3 {
		<-c.oldTimeout
	}
	return c.Conn.SetReadDeadline(t)
}

func (c *rxAuditDeadlineConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if rxIsTimeout(err) {
		select {
		case <-c.oldTimeout:
		default:
			close(c.oldTimeout)
		}
	}
	return n, err
}

// Item 4: a provisional witness (goroutine path) whose CCS comes 450 ms later, before
// the witness's end, is cleared, even when its stall budget ran out while the commit
// set the witness's deadline.
func TestRXAuditBackgroundWitnessPreviousTimeout(t *testing.T) {
	first := rxPipeLeaf("first", rxBlackhole)
	timed := make(chan struct{})
	loser := rxLeaf("background", func(context.Context, *C.Metadata) (net.Conn, error) {
		a, b := net.Pipe()
		go func() {
			defer b.Close()
			rxScript(rxPiece{0, rxTaggedServerHello(0xaa)}, rxPiece{450 * time.Millisecond, rxCCS})(b)
		}()
		return &rxAuditDeadlineConn{
			Conn:       outbound.NewConn(a, &rxE2ENode{Direct: outbound.NewDirect(), name: "background"}),
			oldTimeout: timed,
		}, nil
	}, 100)
	reply := rxFlightOf(rxTaggedServerHello(0xcc))
	winner := rxPipeLeaf("winner", rxScript(rxPiece{0, reply}))
	_, s := rxFbGroup(t, rxRelayOpt, first, loser, winner)
	s.timing = rxTiming{t0Min: 75 * time.Millisecond, t0Max: 75 * time.Millisecond, step: 75 * time.Millisecond, deadline: 1200 * time.Millisecond}
	c, got, _ := rxTLSRound(t, s, len(reply), 2*time.Second)
	require.Equal(t, reply, got)
	require.Equal(t, "winner", c.Chains()[0])
	select {
	case <-timed:
	case <-time.After(2 * time.Second):
		t.Fatal("the stall budget's timeout never came")
	}
	assert.Never(t, func() bool { return rxAvoided(s, loser, rxMetaTarget) },
		1500*time.Millisecond, 20*time.Millisecond, "answered before the witness's end: cleared")
}
