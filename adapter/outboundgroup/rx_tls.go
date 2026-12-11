package outboundgroup

// mihomo-rx (rx8): which client bytes an outer relay may replay, and which reply wins.
//
// Only one complete TLS ClientHello is replayed: its handshake message, assembled from
// whole TLS records, at most rxFailoverBufCap bytes. A ClientHello offering early_data
// (0-RTT), a malformed one, a bigger one or anything that is not TLS is not replayed:
// such a connection keeps the route that connected first (dial-phase relay only).
//
// A ClientHello is replayed only when its last record ends exactly where the message
// ends (nothing else rides along), and its extensions end exactly where its body ends.
//
// A reply wins only with a whole ServerHello: its handshake message collected from
// handshake records (one or several), at most rxServerHelloMax bytes, that parses, and
// then more of the server's flight (§15): a further record header after the record the
// ServerHello ends in (a plausible one: content type 20-23, version 3.x, a length of 1
// to 2^14+256; other bytes there make the reply invalid), or, when that record carries
// more handshake messages after it
// (TLS 1.2 may put its whole flight in one record), that record complete. A bare
// ServerHello is provisional (rxReplyHello): every server sends more right after it (a
// TLS 1.3 server its CCS or encrypted flight, a TLS 1.2 one its Certificate... or, when
// it resumes, CCS and Finished), except after a HelloRetryRequest, which wins alone. A
// reply that stops before (the route closes, the plan's deadline passes, or nothing
// follows a provisional ServerHello within its stall budget) is a failure. An alert or
// any other byte is not a win and not evidence against anyone.

const (
	rxTLSHandshake   = 0x16
	rxTLSRecordMax   = 16384 + 2048 // TLSCiphertext bound; a ClientHello record is far below
	rxHSClientHello  = 0x01
	rxHSServerHello  = 0x02
	rxExtEarlyData   = 42
	rxServerHelloMin = 38      // version, random, session id length, suite, compression
	rxServerHelloMax = 8 << 10 // far above a post-quantum key share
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
	if len(p) != extLen { // the extensions end where the body ends
		return false, false
	}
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

type rxReplyVerdict uint8

const (
	rxReplyMore    rxReplyVerdict = iota // a ServerHello so far: more bytes are needed
	rxReplyValid                         // a whole ServerHello and more of the flight, or a HelloRetryRequest
	rxReplyInvalid                       // anything else: an alert, not TLS, malformed
	rxReplyHello                         // a whole ServerHello, nothing after it yet: provisional (§15)
)

// pending reports whether the reply is still undecided: no win, no answer yet.
func (v rxReplyVerdict) pending() bool { return v == rxReplyMore || v == rxReplyHello }

// rxHRRRandom is the random of a HelloRetryRequest (RFC 8446 4.1.3): SHA-256 of
// "HelloRetryRequest".
var rxHRRRandom = [32]byte{
	0xCF, 0x21, 0xAD, 0x74, 0xE5, 0x9A, 0x61, 0x11, 0xBE, 0x1D, 0x8C, 0x02, 0x1E, 0x65, 0xB8, 0x91,
	0xC2, 0xA2, 0x11, 0x16, 0x7A, 0xBB, 0x8C, 0x5E, 0x07, 0x9E, 0x09, 0xE2, 0xC8, 0xA8, 0x33, 0x9C,
}

// rxJudgeReply looks at a server's first bytes: a ServerHello, collected from handshake
// records, wins once it is whole, parses and more of the server's flight came after it
// (see the file comment); a whole one with nothing after it yet is rxReplyHello.
func rxJudgeReply(b []byte) rxReplyVerdict {
	v, _ := rxJudgeReplyTail(b)
	return v
}

// rxFollowMax bounds the record after a ServerHello: a TLS 1.3 TLSCiphertext (2^14 +
// 256), above a TLS 1.2 flight's plaintext records.
const rxFollowMax = 16384 + 256

// rxFollowHeader judges the bytes after the ServerHello's record: they must start a
// plausible TLS record (content type 20-23, version 3.x, a length of 1 to rxFollowMax).
// whole: its header is complete.
func rxFollowHeader(h []byte) (ok, whole bool) {
	if len(h) >= 1 && (h[0] < 20 || h[0] > 23) {
		return false, false
	}
	if len(h) >= 2 && h[1] != 0x03 {
		return false, false
	}
	if len(h) >= 3 && h[2] > 0x04 {
		return false, false
	}
	if len(h) < 5 {
		return true, false
	}
	l := int(h[3])<<8 | int(h[4])
	return l >= 1 && l <= rxFollowMax, true
}

// rxJudgeReplyTail is rxJudgeReply; for rxReplyHello, tail tells that the ServerHello's
// record carries more after it (a TLS 1.2 flight in one record) and is not whole yet.
func rxJudgeReplyTail(b []byte) (v rxReplyVerdict, tail bool) {
	var hs [4]byte // the handshake header, once collected
	got := 0       // handshake bytes seen so far
	msgEnd := -1   // handshake bytes up to the end of the ServerHello, once known
	var body []byte
	for off := 0; ; {
		if len(b)-off < 5 {
			h := b[off:]
			if (len(h) >= 1 && h[0] != rxTLSHandshake) || (len(h) >= 2 && h[1] != 0x03) {
				return rxReplyInvalid, false
			}
			return rxReplyMore, false
		}
		h := b[off : off+5]
		rl := int(h[3])<<8 | int(h[4])
		if h[0] != rxTLSHandshake || h[1] != 0x03 || rl == 0 || rl > rxTLSRecordMax {
			return rxReplyInvalid, false
		}
		rec := b[off+5:]
		if len(rec) > rl {
			rec = rec[:rl]
		}
		for i, x := range rec {
			if got < 4 {
				hs[got] = x
				got++
				if got == 1 && x != rxHSServerHello {
					return rxReplyInvalid, false
				}
				if got == 4 {
					l := int(hs[1])<<16 | int(hs[2])<<8 | int(hs[3])
					if l < rxServerHelloMin || l > rxServerHelloMax {
						return rxReplyInvalid, false
					}
					msgEnd = 4 + l
					body = make([]byte, 0, l)
				}
				continue
			}
			body = append(body, x)
			got++
			if got == msgEnd {
				if !rxServerHelloParses(body) {
					return rxReplyInvalid, false
				}
				if [32]byte(body[2:34]) == rxHRRRandom { // the client sends a new ClientHello first
					return rxReplyValid, false
				}
				if i+1 < rl { // more handshake messages in its record: won once it is whole
					if len(rec) == rl {
						return rxReplyValid, false
					}
					return rxReplyHello, true
				}
				switch ok, whole := rxFollowHeader(b[off+5+rl:]); { // the next record's header
				case !ok:
					return rxReplyInvalid, false
				case whole:
					return rxReplyValid, false
				}
				return rxReplyHello, false
			}
		}
		if len(rec) < rl {
			return rxReplyMore, false // the rest of this record is still to come
		}
		off += 5 + rl
	}
}

// rxServerHelloParses checks the layout of a ServerHello body: the fixed fields, and
// extensions (if any) that end exactly where the body ends.
func rxServerHelloParses(body []byte) bool {
	p := body[2+32:] // version, random
	if len(p) < 1 || int(p[0]) > 32 || len(p) < 1+int(p[0])+3 {
		return false
	}
	p = p[1+int(p[0])+3:] // session id, suite, compression
	if len(p) == 0 {
		return true
	}
	if len(p) < 2 || int(p[0])<<8|int(p[1]) != len(p)-2 {
		return false
	}
	for p = p[2:]; len(p) > 0; {
		if len(p) < 4 || len(p) < 4+(int(p[2])<<8|int(p[3])) {
			return false
		}
		p = p[4+(int(p[2])<<8|int(p[3])):]
	}
	return true
}
