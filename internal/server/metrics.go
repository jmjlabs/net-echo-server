package server

import "sync/atomic"

// Snapshot represents a point-in-time view of server telemetry counters.
type Snapshot struct {
	ActiveTCPConns   int64
	TotalTCPConns    uint64
	RejectedTCPConns uint64
	TCPBytesEchoed   uint64
	UDPPacketsEchoed uint64
	UDPBytesEchoed   uint64
	ReadErrors       uint64
	WriteErrors      uint64
}

type metrics struct {
	activeTCPConns   atomic.Int64
	totalTCPConns    atomic.Uint64
	rejectedTCPConns atomic.Uint64
	tcpBytesEchoed   atomic.Uint64
	udpPacketsEchoed atomic.Uint64
	udpBytesEchoed   atomic.Uint64
	readErrors       atomic.Uint64
	writeErrors      atomic.Uint64
}

func (m *metrics) snapshot() Snapshot {
	return Snapshot{
		ActiveTCPConns:   m.activeTCPConns.Load(),
		TotalTCPConns:    m.totalTCPConns.Load(),
		RejectedTCPConns: m.rejectedTCPConns.Load(),
		TCPBytesEchoed:   m.tcpBytesEchoed.Load(),
		UDPPacketsEchoed: m.udpPacketsEchoed.Load(),
		UDPBytesEchoed:   m.udpBytesEchoed.Load(),
		ReadErrors:       m.readErrors.Load(),
		WriteErrors:      m.writeErrors.Load(),
	}
}
