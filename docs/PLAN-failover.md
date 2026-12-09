# mihomo-rx: per-connection failover for url-test groups (plan, draft 2026-12-09)

## Problem

url-test picks the node from health checks every 60 s. A node can break between
two checks (e.g. 加拿大落地 / Zgo entry on OpenClash: checks pass, real
connections time out). Until the next check, every new connection goes to the
broken node and the app sees a timeout. Scoring and recheck do not help here.

Goal: new connections never fail because one member of the group is broken;
the app sees at most ~1-3 s of extra latency on the few connections that hit it.

## What upstream already does

- `URLTest.DialContext` → `onDialFailed`: after `max-failed-times` dial errors
  within `timeout`, run a full health check. Only dial/first-write errors count,
  not "connected but no reply".
- `tunnel.handleTCPConn` → `retry(...)`: up to 10 tries on dial errors, but each
  retry calls `fast()` again and gets the same broken node.

## Design

New option on url-test groups (upstream ignores unknown keys):

```yaml
failover: true          # per-connection failover inside the group
failover-timeout: 3000  # cap in ms for "no reply" detection (see T below)
```

### 1. Dial error → dial another member immediately

In `URLTest.DialContext` (and `ListenPacketContext` for UDP): if dialing the
selected node fails, pick the best other alive member (score order, excluding
the failed one) and dial it once. Return that connection if it works.

### 2. Connected but no reply → reconnect and replay (TCP)

The group wraps the returned conn in `rxFailoverConn`:

- Arms only when the client speaks first and the first write is a TLS
  ClientHello (`16 03 0x`). Replaying a ClientHello on a new path is safe; plain
  HTTP/other protocols are not replayed (a POST could run twice). Server-first
  protocols (SSH etc.) are not armed.
- Buffers everything the client writes until the first byte comes back (cap
  64 KiB; over the cap → disarm, behave like upstream).
- Timer T from the first write. When it fires with no byte received: close the
  old conn (unblocks the pending Read), dial the best other member, replay the
  buffered bytes, continue reading from the new conn. Also triggers if the old
  conn returns an error/EOF before any byte.
- At most one failover per connection; the second conn runs without a timer.
- After the first byte the wrapper is a plain pass-through.
- T per node: `clamp(2 × node's median delay, 1500 ms, failover-timeout)`.
  The health-check delay is a full TLS handshake + HEAD through the node, which
  is longer than time-to-first-byte, so 2× leaves room for jitter.
- Forwards `NeedHandshake`/EarlyConn so tunnel still writes the peeked first
  bytes inside its retry loop (VLESS etc. connect lazily on first write).

### 3. Blame a node only with proof

A failure is charged to the node only when the alternative member succeeded
for the same connection (alt delivered the first byte / alt dial worked).
If the alternative also fails, it is the destination's problem (site down,
blocked IP): no penalty, and the connection behaves like upstream.

Charged failures:

- mark the node suspect (existing rx state; selection avoids it at once), and
- add a "real failure" to its score: `score = median + (test fails + real
  fails in the last 10 min) × fail-penalty`. Unlike the suspect mark, this is
  not cleared by the next passing health check, so a node that passes checks
  but fails real traffic (the Zgo case) stays out for ~10 min instead of coming
  back every minute.
- When a node is proven bad, other connections on it still waiting for their
  first byte fail over at once instead of waiting for their own timer.

### 4. Logs

```
[rx] 加拿大落地: Zgo 中转 no reply in 1500ms (claude.ai:443), retried via DMIT 中转: ok
[rx] 加拿大落地: Zgo 中转 dial failed (...), retried via DMIT 中转: ok
[rx] 加拿大落地: Zgo 中转 no reply, DMIT 中转 failed too: destination problem, no penalty
```

## Limits (stated plainly)

- A connection that already got data and then dies mid-stream (e.g. a streaming
  reply stalls) cannot be moved. The app has to reconnect; its reconnect goes to
  a good node because the group has switched.
- UDP/QUIC: only case 1 (dial error). No reply detection for UDP.
- Non-TLS client-first traffic: only case 1.
- The dashboard may keep showing the first node in the chain of a connection
  that failed over (tracker snapshots chains at creation). Cosmetic.
- One extra wrapper layer on every TCP connection of these groups; pass-through
  after the first byte.

## Code

- New `adapter/outboundgroup/rx_failover.go` (~250 lines): alt-member choice,
  `rxFailoverConn`, real-failure ring per node, "proven bad" broadcast, logs.
- `urltest.go`: option fields + 2 hook lines in DialContext/ListenPacketContext.
- `rx_urltest.go`: real fails added to `score`.
- Tests (~300 lines, -race): fake node that accepts and never replies, refusing
  node, destination-down case (no penalty), buffer cap, server-first protocol
  not armed, concurrent waiters released on proof, e2e with an httptest TLS
  server through DIRECT-based nodes (fails with `failover: false`).

## Rollout

1. Implement + tests, one Codex review round (triage, no loop).
2. Local build rx3, swap on OpenClash first (the Zgo case is there), keep rx2
   as rollback; add `failover: true` to the 4 url-test groups in Sub-Store.
3. Watch `[rx]` logs; then workstation; CI release rx-v1.19.34.3.
