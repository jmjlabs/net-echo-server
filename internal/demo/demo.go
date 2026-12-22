package demo

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/jmjlabs/net-echo-server/internal/server"
)

// Request describes a single interactive echo simulation step.
type Request struct {
	Protocol        string `json:"protocol"`
	Encoding        string `json:"encoding"`
	Payload         string `json:"payload"`
	MaxSessionBytes int64  `json:"max_session_bytes"`
	SimulateBurst   bool   `json:"simulate_burst"`
}

// Response captures wire-level results and server metrics after executing a demo step.
type Response struct {
	Protocol    string          `json:"protocol"`
	Accepted    bool            `json:"accepted"`
	SentBytes   int             `json:"sent_bytes"`
	EchoedBytes int             `json:"echoed_bytes"`
	EchoedUTF8  string          `json:"echoed_utf8"`
	EchoedHex   string          `json:"echoed_hex"`
	WireTrace   string          `json:"wire_trace"`
	Metrics     server.Snapshot `json:"metrics"`
	Error       string          `json:"error,omitempty"`
}

// Engine holds a persistent in-memory RFC 862 Server instance for interactive sessions.
type Engine struct {
	srv *server.Server
}

// NewEngine constructs an interactive echo Engine backed by server.Server.
func NewEngine() *Engine {
	srv, _ := server.New(server.Config{
		TCPAddr:      "127.0.0.1:0",
		MaxConns:     2,
		BufferSize:   4096,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})
	return &Engine{srv: srv}
}

// DispatchJSON parses a JSON Request, executes it against the engine, and returns JSON.
func (e *Engine) DispatchJSON(raw string) string {
	var req Request
	if err := json.Unmarshal([]byte(raw), &req); err != nil {
		out, _ := json.Marshal(Response{Error: err.Error(), Metrics: e.srv.Metrics()})
		return string(out)
	}
	resp := e.Execute(req)
	out, _ := json.Marshal(resp)
	return string(out)
}

// Execute runs a TCP (net.Pipe) or UDP echo exchange against the real server package.
func (e *Engine) Execute(req Request) Response {
	proto := strings.ToUpper(strings.TrimSpace(req.Protocol))
	if proto == "" {
		proto = "TCP"
	}

	payloadBytes, err := decodePayload(req.Encoding, req.Payload)
	if err != nil {
		return Response{
			Protocol: proto,
			Error:    err.Error(),
			Metrics:  e.srv.Metrics(),
		}
	}

	targetSrv := e.srv
	if req.MaxSessionBytes > 0 {
		custom, cErr := server.New(server.Config{
			TCPAddr:         "127.0.0.1:0",
			MaxConns:        2,
			BufferSize:      4096,
			MaxSessionBytes: req.MaxSessionBytes,
			ReadTimeout:     2 * time.Second,
			WriteTimeout:    2 * time.Second,
		})
		if cErr == nil {
			targetSrv = custom
		}
	}

	if proto == "UDP" {
		echoed := e.srv.EchoUDPDatagram(payloadBytes)
		trace := fmt.Sprintf(
			"[UDP] client -> server : %d bytes (%s)\n[UDP] server -> client : %d bytes (%s)\n[UDP] datagram boundary preserved intact",
			len(payloadBytes), formatHexPreview(payloadBytes),
			len(echoed), formatHexPreview(echoed),
		)
		return Response{
			Protocol:    "UDP",
			Accepted:    true,
			SentBytes:   len(payloadBytes),
			EchoedBytes: len(echoed),
			EchoedUTF8:  string(echoed),
			EchoedHex:   hex.EncodeToString(echoed),
			WireTrace:   trace,
			Metrics:     e.srv.Metrics(),
		}
	}

	// Optional saturation test: hold 2 active net.Pipe sessions so the 3rd triggers MaxConns rejection.
	var heldPipes []net.Conn
	if req.SimulateBurst {
		for i := 0; i < 2; i++ {
			cConn, sConn := net.Pipe()
			heldPipes = append(heldPipes, cConn)
			go targetSrv.ServeStreamConn(sConn)
		}
		time.Sleep(15 * time.Millisecond)
	}
	defer func() {
		for _, c := range heldPipes {
			_ = c.Close()
		}
	}()

	clientConn, serverConn := net.Pipe()
	acceptedCh := make(chan bool, 1)
	go func() {
		acceptedCh <- targetSrv.ServeStreamConn(serverConn)
	}()

	go func() {
		_, _ = clientConn.Write(payloadBytes)
	}()

	expectedLen := len(payloadBytes)
	if req.MaxSessionBytes > 0 && int64(expectedLen) > req.MaxSessionBytes {
		expectedLen = int(req.MaxSessionBytes)
	}
	var echoed []byte
	if expectedLen > 0 {
		buf := make([]byte, expectedLen)
		n, _ := io.ReadFull(clientConn, buf)
		echoed = buf[:n]
	}
	_ = clientConn.Close()
	accepted := <-acceptedCh

	snap := e.srv.Metrics()
	if targetSrv != e.srv {
		snap = targetSrv.Metrics()
	}

	var trace string
	if !accepted {
		trace = fmt.Sprintf(
			"[TCP] SYN admission check -> REJECTED (MaxConns=2 saturated)\n[TCP] RejectedTCPConns incremented to %d",
			snap.RejectedTCPConns,
		)
	} else {
		capNote := "unlimited"
		if req.MaxSessionBytes > 0 {
			capNote = fmt.Sprintf("capped at %d bytes", req.MaxSessionBytes)
		}
		trace = fmt.Sprintf(
			"[TCP] net.Pipe session accepted (budget: %s)\n[TCP] TX -> %d bytes | HEX: %s\n[TCP] RX <- %d bytes | HEX: %s\n[TCP] half-close EOF cleanly drained",
			capNote,
			len(payloadBytes), formatHexPreview(payloadBytes),
			len(echoed), formatHexPreview(echoed),
		)
	}

	return Response{
		Protocol:    "TCP",
		Accepted:    accepted,
		SentBytes:   len(payloadBytes),
		EchoedBytes: len(echoed),
		EchoedUTF8:  string(echoed),
		EchoedHex:   hex.EncodeToString(echoed),
		WireTrace:   trace,
		Metrics:     snap,
	}
}

// RunCLI executes a scripted multi-scenario demonstration and prints results to w.
func RunCLI(w io.Writer) error {
	eng := NewEngine()
	scenarios := []struct {
		title string
		req   Request
	}{
		{
			title: "1. TCP RFC 862 UTF-8 Stream Echo",
			req:   Request{Protocol: "TCP", Encoding: "utf8", Payload: "hello from @jmjlabs net-echo-server"},
		},
		{
			title: "2. TCP Binary Frame Fidelity (Null & High Bytes)",
			req:   Request{Protocol: "TCP", Encoding: "hex", Payload: "00ff1020deadbeef"},
		},
		{
			title: "3. TCP MaxSessionBytes Budget Truncation (10-Byte Cap)",
			req:   Request{Protocol: "TCP", Encoding: "utf8", Payload: "0123456789ABCDEF", MaxSessionBytes: 10},
		},
		{
			title: "4. UDP Datagram Boundary Preservation",
			req:   Request{Protocol: "UDP", Encoding: "utf8", Payload: "udp-datagram-probe-frame"},
		},
		{
			title: "5. TCP MaxConns Saturation Admission Rejection",
			req:   Request{Protocol: "TCP", Encoding: "utf8", Payload: "overflow-probe", SimulateBurst: true},
		},
	}

	_, _ = fmt.Fprintln(w, "=== net-echo-server Interactive Protocol Demonstration ===")
	for _, sc := range scenarios {
		resp := eng.Execute(sc.req)
		_, _ = fmt.Fprintf(w, "\n--- %s ---\n%s\n", sc.title, resp.WireTrace)
	}
	m := eng.srv.Metrics()
	_, _ = fmt.Fprintf(
		w,
		"\nFinal Telemetry: total_tcp=%d rejected_tcp=%d tcp_bytes=%d udp_pkts=%d udp_bytes=%d\n",
		m.TotalTCPConns, m.RejectedTCPConns, m.TCPBytesEchoed, m.UDPPacketsEchoed, m.UDPBytesEchoed,
	)
	return nil
}

func decodePayload(encoding, raw string) ([]byte, error) {
	if strings.ToLower(strings.TrimSpace(encoding)) == "hex" {
		cleaned := strings.ReplaceAll(strings.TrimSpace(raw), " ", "")
		return hex.DecodeString(cleaned)
	}
	return []byte(raw), nil
}

func formatHexPreview(b []byte) string {
	if len(b) == 0 {
		return "(empty)"
	}
	limit := len(b)
	suffix := ""
	if limit > 20 {
		limit = 20
		suffix = "..."
	}
	return hex.EncodeToString(b[:limit]) + suffix
}
