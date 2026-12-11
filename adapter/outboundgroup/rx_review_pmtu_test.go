package outboundgroup

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRXPMTUDirectProofDoesNotRefreshTLSSample(t *testing.T) {
	m1, m2 := rxLeaf("m1", rxRefused, 100), rxLeaf("m2", rxRefused, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	var dialed string
	e.s.handshake = func(_ context.Context, _ C.Proxy, addr string, _ time.Duration) error {
		dialed = addr
		if addr == "old.a.example:443" {
			return errors.New("old TLS endpoint no longer accepts connections")
		}
		return nil
	}
	e.s.memberProof(m1, "a.example", "old.a.example:443", m2)
	e.clk.Add(time.Second)
	e.s.memberProof(m1, "b.example", "www.b.example:443", m2)
	e.clk.Add(time.Second)
	e.s.memberProof(m1, "a.example", "", m2)
	e.clk.Add(70 * time.Second)

	e.pr.set("m1", 0, "m2", 80)
	e.cue(m1, nil)
	e.pr.set("m1", 120)
	e.confirm()

	assert.Equal(t, "www.b.example:443", dialed, "the newest TLS sample belongs to b.example")
	assert.Equal(t, rxGood, e.member(m1).state, "the obsolete TLS endpoint should not degrade the member")
}

func TestRXPMTUConfirmDoesNotDegradeALPNRequiredTarget(t *testing.T) {
	cert, err := rxPMTUCert()
	require.NoError(t, err)
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2"},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if !slices.Contains(hello.SupportedProtos, "h2") {
				return nil, errors.New("this service requires an h2 ALPN offer")
			}
			return nil, nil
		},
	}
	var servers sync.WaitGroup
	t.Cleanup(servers.Wait)
	dial := func(_ context.Context, _ *C.Metadata) (net.Conn, error) {
		client, server := net.Pipe()
		servers.Add(1)
		go func() {
			defer servers.Done()
			defer server.Close()
			_ = tls.Server(server, cfg).Handshake()
		}()
		return client, nil
	}
	m1, m2 := rxLeaf("m1", dial, 100), rxLeaf("m2", dial, 100)
	e := newRXDeg(t, rxDegOpt, m1, m2).gate()
	rxTwoDomains(e, m1, m2)
	e.clk.Add(70 * time.Second)
	e.pr.set("m1", 0, "m2", 80)
	e.cue(m1, nil)
	e.pr.set("m1", 120)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	md := &C.Metadata{NetWork: C.TCP}
	require.NoError(t, md.SetRemoteAddress("cdn.b.example:443"))
	conn, err := m1.DialContext(ctx, md)
	require.NoError(t, err)
	defer conn.Close()
	client := tls.Client(conn, &tls.Config{ServerName: md.Host, InsecureSkipVerify: true, NextProtos: []string{"h2"}})
	require.NoError(t, client.HandshakeContext(ctx), "the application TLS handshake works through m1")
	require.Equal(t, "h2", client.ConnectionState().NegotiatedProtocol)

	e.confirm()
	assert.NotEqual(t, rxDegraded, e.member(m1).state, "a TLS offer both members would reject is not evidence against m1")
}
