package outboundgroup

// mihomo-rx (rx8): which client bytes an outer relay may replay, and which reply wins.
//
// Only one complete TLS ClientHello is replayed: its handshake message, assembled from
// whole TLS records, at most rxFailoverBufCap bytes. A ClientHello offering early_data
// (0-RTT), a malformed one, a bigger one or anything that is not TLS is not replayed:
// such a connection keeps the route that connected first (dial-phase relay only).
//
// A ClientHello is replayed only when its last record ends exactly where the message
// ends (nothing else rides along). A reply wins only when its first record is a
// handshake record whose length covers a handshake header and whose message is a
// ServerHello (a HelloRetryRequest has the same message type). An alert or any other byte is not
// a win and not evidence against anyone.

const (
	rxTLSHandshake   = 0x16
	rxTLSRecordMax   = 16384 + 2048 // TLSCiphertext bound; a ClientHello record is far below
	rxHSClientHello  = 0x01
	rxHSServerHello  = 0x02
	rxExtEarlyData   = 42
	rxReplyJudgeSize = 6 // record header + handshake type
)

type rxHelloKind uint8

const (
	rxHelloMore   rxHelloKind = iota // a ClientHello so far: more bytes are needed
	rxHelloReplay                    // a complete ClientHello that may be replayed
	rxHelloNo                        // not replayable
)

// rxClassifyHello looks at the client's first bytes. For rxHelloReplay, n is the length
// of the ClientHello block (whole records); bytes after it are not part of the replay.
// need is a hint of the block size once the first record header is known (0: unknown).
func rxClassifyHello(b []byte) (kind rxHelloKind, n int, need int, why string) {
	if len(b) == 0 {
		return rxHelloMore, 0, 0, ""
	}
	if b[0] != rxTLSHandshake {
		return rxHelloNo, 0, 0, "not TLS"
	}
	if len(b) >= 3 && (b[1] != 0x03 || b[2] > 0x04) {
		return rxHelloNo, 0, 0, "not TLS"
	}
	if len(b) >= 6 && b[5] != rxHSClientHello {
		return rxHelloNo, 0, 0, "not a ClientHello"
	}
	// walk whole records, collecting the handshake message
	var msg []byte // handshake bytes so far (only up to what is needed to parse)
	msgLen := -1   // length of the handshake message incl. its 4-byte header, once known
	off := 0
	for {
		if len(b)-off < 5 {
			if need == 0 && off == 0 {
				return rxHelloMore, 0, 0, ""
			}
			if msgLen >= 0 { // the rest of the message in one more record, at least
				if est := off + 5 + msgLen - len(msg); est > need && est <= rxFailoverBufCap {
					need = est
				}
			}
			return rxHelloMore, 0, need, ""
		}
		h := b[off : off+5]
		if h[0] != rxTLSHandshake || h[1] != 0x03 || h[2] > 0x04 {
			return rxHelloNo, 0, 0, "malformed ClientHello"
		}
		rl := int(h[3])<<8 | int(h[4])
		if rl == 0 || rl > rxTLSRecordMax {
			return rxHelloNo, 0, 0, "malformed ClientHello"
		}
		end := off + 5 + rl
		if end > rxFailoverBufCap {
			return rxHelloNo, 0, 0, "ClientHello too big"
		}
		if need < end {
			need = end
		}
		if len(b) < end {
			if msgLen < 0 && len(b)-off-5 >= 4 && len(msg) == 0 {
				p := b[off+5:]
				msgLen = 4 + (int(p[1])<<16 | int(p[2])<<8 | int(p[3]))
				if msgLen > rxFailoverBufCap {
					return rxHelloNo, 0, 0, "ClientHello too big"
				}
				if est := off + 5 + msgLen; est > need && est <= rxFailoverBufCap {
					need = est // one record holds it: the usual case
				}
			}
			return rxHelloMore, 0, need, ""
		}
		if len(msg) == 0 && rl >= 4 {
			// the usual case: the whole message in this one record, parsed in place
			p := b[off+5 : end]
			if p[0] != rxHSClientHello {
				return rxHelloNo, 0, 0, "not a ClientHello"
			}
			if l := 4 + (int(p[1])<<16 | int(p[2])<<8 | int(p[3])); l <= rl {
				if l != rl { // more after the ClientHello in its record: not ours to replay
					return rxHelloNo, 0, 0, "ClientHello record carries more"
				}
				if early, ok := rxHelloEarlyData(p[4:l]); !ok {
					return rxHelloNo, 0, 0, "malformed ClientHello"
				} else if early {
					return rxHelloNo, 0, 0, "ClientHello with early_data"
				}
				return rxHelloReplay, end, end, ""
			}
		}
		msg = append(msg, b[off+5:end]...)
		off = end
		if msgLen < 0 && len(msg) >= 4 {
			if msg[0] != rxHSClientHello {
				return rxHelloNo, 0, 0, "not a ClientHello"
			}
			msgLen = 4 + (int(msg[1])<<16 | int(msg[2])<<8 | int(msg[3]))
			if msgLen > rxFailoverBufCap {
				return rxHelloNo, 0, 0, "ClientHello too big"
			}
		}
		if msgLen >= 0 && len(msg) >= msgLen {
			if len(msg) != msgLen { // the last record carries more after the ClientHello
				return rxHelloNo, 0, 0, "ClientHello record carries more"
			}
			if early, ok := rxHelloEarlyData(msg[4:msgLen]); !ok {
				return rxHelloNo, 0, 0, "malformed ClientHello"
			} else if early {
				return rxHelloNo, 0, 0, "ClientHello with early_data"
			}
			return rxHelloReplay, off, off, ""
		}
	}
}

// rxHelloEarlyData parses a ClientHello body for the early_data extension; ok is false
// when the body does not parse.
func rxHelloEarlyData(body []byte) (early bool, ok bool) {
	p := body
	skip := func(n int) bool {
		if len(p) < n {
			return false
		}
		p = p[n:]
		return true
	}
	vec := func(lenBytes int) bool {
		if len(p) < lenBytes {
			return false
		}
		n := 0
		for i := 0; i < lenBytes; i++ {
			n = n<<8 | int(p[i])
		}
		return skip(lenBytes + n)
	}
	if !skip(2+32) || !vec(1) || !vec(2) || !vec(1) { // version, random, session id, suites, compression
		return false, false
	}
	if len(p) == 0 {
		return false, true // no extensions
	}
	if len(p) < 2 {
		return false, false
	}
	extLen := int(p[0])<<8 | int(p[1])
	p = p[2:]
	if len(p) < extLen {
		return false, false
	}
	p = p[:extLen]
	for len(p) > 0 {
		if len(p) < 4 {
			return false, false
		}
		typ := int(p[0])<<8 | int(p[1])
		l := int(p[2])<<8 | int(p[3])
		if len(p) < 4+l {
			return false, false
		}
		if typ == rxExtEarlyData {
			early = true
		}
		p = p[4+l:]
	}
	return early, true
}

// rxIsServerHello reports whether a reply's first bytes are a handshake record carrying
// a ServerHello (or a HelloRetryRequest, which has the same type).
func rxIsServerHello(b []byte) bool {
	return len(b) >= rxReplyJudgeSize && b[0] == rxTLSHandshake && b[1] == 0x03 &&
		int(b[3])<<8|int(b[4]) >= 4 && // the record holds at least a handshake header
		b[5] == rxHSServerHello
}
