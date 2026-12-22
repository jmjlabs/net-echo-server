# net-echo-server

Dual-stack TCP and UDP network echo protocol server implementing RFC 862 in Go 1.27 with bounded concurrency, half-close stream semantics, pooled packet buffers, and atomic telemetry.

## System Intention & Functional Specification

`net-echo-server` provides a deterministic wire-level diagnostic and latency-verification endpoint over both connection-oriented TCP streams and connectionless UDP datagrams:

- **RFC 862 Stream & Datagram Fidelity:** Mirrors arbitrary binary payloads byte-for-byte over TCP (port `7007` by default, configurable to `7` or ephemeral ports) and preserves exact datagram boundaries up to 65,535 bytes over UDP.
- **Bounded Resource Controls:** Enforces maximum concurrent TCP sessions via a non-blocking semaphore, configurable per-read idle deadlines, per-write chunk deadlines, and optional per-session byte budgets.
- **Graceful Lifecycle Management:** Coordinates OS signal interception (`SIGINT`, `SIGTERM`), stops listener loops atomically, drains active sessions within a bounded context window, and forcefully closes stalled descriptors if the drain deadline expires.
- **Lock-Free Telemetry:** Tracks active connections, cumulative connections, rejected burst connections, TCP/UDP byte counters, and I/O errors through atomic primitives.

## Architecture & Data Flow

```text
                       +-----------------------------------+
   TCP Stream Peers    |          net-echo-server          |
  ===================> |  +-------------+   +-----------+  |
   [SYN / Data / FIN]  |  | TCP Accept  |-->| Semaphore |  |
                       |  |    Loop     |   | (MaxConns)|  |
                       |  +-------------+   +-----+-----+  |
                       |                          |        |
                       |                          v        |
                       |                 +----------------+ |
                       |                 | Session Worker | |
                       |                 | - sync.Pool    | |
                       |                 | - Deadlines    | |
                       |                 | - CloseWrite() | |
                       |                 +--------+-------+ |
                       |                          |        |
   UDP Datagram Peers  |  +-------------+         v        |
  ===================> |  | UDP Packet  |-->+------------+ |
   [ReadFrom/WriteTo]  |  |    Loop     |   |   Atomic   | |
                       |  +-------------+   |  Metrics   | |
                       +--------------------+------------+--+
```

## Module Responsibilities

| Module / File | Responsibility |
| :--- | :--- |
| `cmd/net-echo-server/main.go` | CLI flag parsing, JSON structured logging (`log/slog`), signal handling, and graceful shutdown orchestration. |
| `internal/server/config.go` | Configuration schema normalization, validation rules, and buffer/concurrency defaults. |
| `internal/server/metrics.go` | Lock-free `sync/atomic` counters and point-in-time `Snapshot` export. |
| `internal/server/server.go` | Dual-stack TCP/UDP listeners, semaphore admission control, pooled buffer lifecycle, half-close TCP handling, and drain coordination. |
| `internal/server/stream.go` | `net.Conn` stream entry point (`ServeStreamConn`) and datagram mirror (`EchoUDPDatagram`) shared by live sockets and virtual `net.Pipe()` harnesses. |
| `internal/demo/demo.go` | Self-contained RFC 862 demonstration engine driving real `server.Server` sessions for both `make demo` CLI runs and the Go WebAssembly browser playground. |
| `cmd/wasm-demo/main.go` | `GOOS=js GOARCH=wasm` bridge exporting `jmjDemoDispatch` to the static GitHub Pages UI (`web/`). |
| `internal/server/server_test.go` | Unit and integration verification covering concurrent binary streams, connection caps, session byte budgets, idle eviction, UDP boundaries, and forced drain timeouts. |

## Design Decisions & Trade-offs

- **Non-Blocking Admission Semaphore vs. Unbounded Goroutines:** Rather than spawning a goroutine unconditionally per `Accept()`, the accept loop acquires a slot from a buffered channel of size `MaxConns` using a non-blocking `select`. Excess connections under saturation are closed immediately and counted in `RejectedTCPConns`, keeping memory usage predictable under connection floods.
- **`sync.Pool` Buffer Reuse vs. Per-Session Heap Allocations:** Each TCP session borrows a fixed-size byte slice (32 KiB default) from `sync.Pool`, reducing garbage-collector pressure during high-churn short-lived diagnostic probes at the trade-off of holding pooled backing arrays across GC cycles.
- **TCP Half-Close (`CloseWrite`) Propagation:** When a client closes its write side (`FIN` / `io.EOF`), the server flushes all buffered echo bytes and invokes `(*net.TCPConn).CloseWrite()` before closing the descriptor, allowing full-duplex peers like `nc` or custom framing harnesses to read trailing bytes without `RST` truncation.

## Time & Space Complexity

*Note: Complexity bounds reflect steady-state behavior for $C$ concurrent TCP sessions, chunk buffer size $B$, and payload length $N$.*

| Operation | Time Complexity | Space Complexity |
| :--- | :--- | :--- |
| TCP Admission Check | $O(1)$ | $O(1)$ per accepted descriptor |
| TCP Stream Echo ($N$ bytes) | $O(N / B)$ syscalls, $O(N)$ byte copy | $O(B)$ pooled buffer per active session |
| UDP Datagram Echo ($P$ bytes) | $O(P)$ per datagram | $O(1)$ steady-state (64 KiB pooled buffer) |
| Server Memory Footprint | — | $O(C \cdot B)$ bounded by `MaxConns * BufferSize` |
| Metrics Snapshot | $O(1)$ | $O(1)$ |

## Edge Cases Handled

- **Half-Closed TCP Streams:** Clients that transmit a payload and immediately issue `shutdown(SHUT_WR)` receive the complete echoed stream rather than an early socket reset.
- **Short Writes on Backpressured Sockets:** `writeFull` loops over partial `conn.Write` completions while refreshing per-chunk write deadlines so kernel send-buffer saturation does not silently drop bytes.
- **Slowloris / Idle Stalls:** Configurable `ReadTimeout` evicts silent connections cleanly without leaking goroutines or semaphore tokens.
- **Unbounded Stream Abuse:** Optional `MaxSessionBytes` truncates echoes cleanly at the exact byte budget and closes the session.
- **Stuck Clients During Server Shutdown:** If active peers hold connections open past the shutdown context deadline, `Shutdown` iterates tracked active descriptors and closes them to unblock `WaitGroup` completion.

## Usage & Verification Commands

```bash
# Run formatting, static analysis, and race-enabled test suite
make lint
make test

# Run self-contained local CLI protocol demonstration
make demo

# Build standalone binary and static GitHub Pages WASM playground (./dist)
make build
make build-pages

# Run TCP & UDP echo server on port 7007
./bin/net-echo-server -tcp-addr :7007 -udp-addr :7007 -max-conns 512

# Verify TCP stream echo
printf "hellojmjlabs\n" | nc -N 127.0.0.1 7007

# Verify UDP datagram echo
printf "udp-probe" | nc -u -w1 127.0.0.1 7007
```

## Key Engineering Learnings

- **Full-Duplex TCP Shutdown Ordering:** Treating `io.EOF` from `Read` as an immediate reason to drop a socket without flushing remaining writes can race with delayed client reads; writing all bytes read prior to `EOF` and issuing `CloseWrite` prevents tail loss.
- **Coordinating `Accept` Loops with `Shutdown`:** Setting an atomic `closing` flag prior to calling `Listener.Close()` lets accept and packet loops distinguish expected `net.ErrClosed` teardown events from transient OS descriptor errors.
- **Datagram Atomicity:** Unlike TCP, each `PacketConn.ReadFrom` call consumes one kernel datagram; sizing the UDP buffer to `65535` bytes avoids silent truncation of large MTU or loopback packets.
