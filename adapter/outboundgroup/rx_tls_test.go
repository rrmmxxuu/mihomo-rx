package outboundgroup

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// rxSplitHello re-frames a one-record ClientHello into records of at most size bytes of
// handshake data each.
func rxSplitHello(hello []byte, size int) []byte {
	msg := hello[5:]
	var out []byte
	for len(msg) > 0 {
		n := size
		if n > len(msg) {
			n = len(msg)
		}
		out = append(out, rxTLSHandshake, 0x03, 0x01, byte(n>>8), byte(n))
		out = append(out, msg[:n]...)
		msg = msg[n:]
	}
	return out
}

func TestRXClassifyHello(t *testing.T) {
	hello := rxClientHello(false, 0)
	big := rxClientHello(false, 3000)
	frag := rxSplitHello(big, 1000) // four records
	early := rxClientHello(true, 0)
	broken := append([]byte(nil), hello...)
	broken[len(broken)-2-2-1-2-len("example.com")+1] = 0xff // server_name extension length runs past the end

	tooBig := []byte{rxTLSHandshake, 0x03, 0x01, 0x40, 0x00, rxHSClientHello, 0x02, 0x00, 0x00} // 128 KiB message
	tooBig = append(tooBig, make([]byte, 0x4000-4)...)

	for _, tc := range []struct {
		name string
		b    []byte
		kind rxHelloKind
		n    int
		need int
		why  string
	}{
		{"nothing yet", nil, rxHelloMore, 0, 0, ""},
		{"record header in part", hello[:3], rxHelloMore, 0, 0, ""},
		{"first bytes", hello[:12], rxHelloMore, 0, len(hello), ""},
		{"whole", hello, rxHelloReplay, len(hello), len(hello), ""},
		{"whole and more", append(append([]byte(nil), hello...), 0x17, 0x03, 0x03, 0, 1, 0), rxHelloReplay, len(hello), len(hello), ""},
		{"padded", big, rxHelloReplay, len(big), len(big), ""},
		{"fragmented, first record", frag[:1005], rxHelloMore, 0, len(big) + 5, ""}, // the rest in one more record
		{"fragmented, whole", frag, rxHelloReplay, len(frag), len(frag), ""},
		{"fragmented and more", append(append([]byte(nil), frag...), 0x14, 0x03, 0x03, 0, 1, 1), rxHelloReplay, len(frag), len(frag), ""},
		{"early_data", early, rxHelloNo, 0, 0, "ClientHello with early_data"},
		{"early_data, fragmented", rxSplitHello(early, 40), rxHelloNo, 0, 0, "ClientHello with early_data"},
		{"HTTP", []byte("GET / HTTP/1.1\r\n"), rxHelloNo, 0, 0, "not TLS"},
		{"SSH", []byte("SSH-2.0-OpenSSH_9.6\r\n"), rxHelloNo, 0, 0, "not TLS"},
		{"bad version", []byte{rxTLSHandshake, 0x02, 0x00}, rxHelloNo, 0, 0, "not TLS"},
		{"not a ClientHello", []byte{rxTLSHandshake, 0x03, 0x03, 0x00, 0x04, rxHSServerHello, 0, 0, 0}, rxHelloNo, 0, 0, "not a ClientHello"},
		{"empty record", []byte{rxTLSHandshake, 0x03, 0x01, 0x00, 0x00, rxHSClientHello}, rxHelloNo, 0, 0, "malformed ClientHello"},
		{"over the record limit", []byte{rxTLSHandshake, 0x03, 0x01, 0xff, 0xff, rxHSClientHello}, rxHelloNo, 0, 0, "malformed ClientHello"},
		{"too big", tooBig, rxHelloNo, 0, 0, "ClientHello too big"},
		{"extensions do not parse", broken, rxHelloNo, 0, 0, "malformed ClientHello"},
		{"alert record in the middle", append(append([]byte(nil), frag[:1005]...), 0x15, 0x03, 0x03, 0, 2, 2, 40), rxHelloNo, 0, 0, "malformed ClientHello"},
	} {
		kind, n, need, why := rxClassifyHello(tc.b)
		assert.Equal(t, tc.kind, kind, tc.name)
		assert.Equal(t, tc.why, why, tc.name)
		if tc.kind == rxHelloReplay {
			assert.Equal(t, tc.n, n, tc.name)
		}
		if tc.need != 0 {
			assert.Equal(t, tc.need, need, tc.name)
		}
	}
}

func TestRXIsServerHello(t *testing.T) {
	assert.True(t, rxIsServerHello(rxServerHello))
	assert.True(t, rxIsServerHello(rxServerHello[:rxReplyJudgeSize]))
	assert.False(t, rxIsServerHello(rxServerHello[:5]), "too short to judge")
	assert.False(t, rxIsServerHello(rxAlert))
	assert.False(t, rxIsServerHello([]byte{rxTLSHandshake, 0x03, 0x03, 0, 4, 0x0b}), "a certificate first")
	assert.False(t, rxIsServerHello([]byte("HTTP/1.1 200 OK\r\n")))
}
