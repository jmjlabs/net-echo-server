package server

import "net"

// ServeStreamConn processes an established stream connection (such as net.Pipe)
// through the exact admission semaphore, pooled buffer, session cap, and atomic metrics path.
func (s *Server) ServeStreamConn(conn net.Conn) bool {
	select {
	case s.sem <- struct{}{}:
	default:
		s.metrics.rejectedTCPConns.Add(1)
		_ = conn.Close()
		return false
	}

	s.trackConn(conn, true)
	s.metrics.totalTCPConns.Add(1)
	s.metrics.activeTCPConns.Add(1)
	defer func() {
		<-s.sem
		s.metrics.activeTCPConns.Add(-1)
		s.trackConn(conn, false)
		_ = conn.Close()
	}()

	s.handleTCPConn(conn)
	return true
}

// EchoUDPDatagram mirrors a single UDP datagram payload and updates UDP telemetry counters.
func (s *Server) EchoUDPDatagram(payload []byte) []byte {
	if len(payload) > maxUDPDatagramBytes {
		payload = payload[:maxUDPDatagramBytes]
	}
	out := make([]byte, len(payload))
	copy(out, payload)
	s.metrics.udpPacketsEchoed.Add(1)
	s.metrics.udpBytesEchoed.Add(uint64(len(out)))
	return out
}
