package server

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Server implements a concurrent RFC 862 echo service over TCP and UDP.
type Server struct {
	cfg     Config
	metrics metrics

	tcpLn   net.Listener
	udpConn net.PacketConn

	sem        chan struct{}
	bufPool    sync.Pool
	udpBufPool sync.Pool

	mu        sync.Mutex
	activeTCP map[net.Conn]struct{}
	started   bool
	closing   atomic.Bool
	wg        sync.WaitGroup
}

// New validates configuration and constructs a new echo Server instance.
func New(cfg Config) (*Server, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	s := &Server{
		cfg:       cfg,
		sem:       make(chan struct{}, cfg.MaxConns),
		activeTCP: make(map[net.Conn]struct{}),
	}
	s.bufPool = sync.Pool{
		New: func() any {
			b := make([]byte, cfg.BufferSize)
			return &b
		},
	}
	s.udpBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, maxUDPDatagramBytes)
			return &b
		},
	}
	return s, nil
}

// Start binds configured TCP and UDP sockets and launches background accept loops.
func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return errors.New("server already started")
	}

	if s.cfg.TCPAddr != "" {
		ln, err := net.Listen("tcp", s.cfg.TCPAddr)
		if err != nil {
			return err
		}
		s.tcpLn = ln
	}

	if s.cfg.UDPAddr != "" {
		pc, err := net.ListenPacket("udp", s.cfg.UDPAddr)
		if err != nil {
			if s.tcpLn != nil {
				_ = s.tcpLn.Close()
			}
			return err
		}
		s.udpConn = pc
	}

	s.started = true

	if s.tcpLn != nil {
		s.wg.Add(1)
		go s.acceptTCPLoop()
	}
	if s.udpConn != nil {
		s.wg.Add(1)
		go s.serveUDPLoop()
	}

	return nil
}

// TCPAddr returns the bound TCP address string, or empty if TCP is disabled.
func (s *Server) TCPAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tcpLn == nil {
		return ""
	}
	return s.tcpLn.Addr().String()
}

// UDPAddr returns the bound UDP address string, or empty if UDP is disabled.
func (s *Server) UDPAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.udpConn == nil {
		return ""
	}
	return s.udpConn.LocalAddr().String()
}

// Metrics returns an atomic point-in-time telemetry snapshot.
func (s *Server) Metrics() Snapshot {
	return s.metrics.snapshot()
}

// Shutdown stops accepting new sessions and drains in-flight connections until ctx expires.
func (s *Server) Shutdown(ctx context.Context) error {
	if !s.closing.CompareAndSwap(false, true) {
		return nil
	}

	s.mu.Lock()
	tcpLn := s.tcpLn
	udpConn := s.udpConn
	s.mu.Unlock()

	if tcpLn != nil {
		_ = tcpLn.Close()
	}
	if udpConn != nil {
		_ = udpConn.Close()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.forceCloseActiveTCP()
		<-done
		return ctx.Err()
	}
}

func (s *Server) forceCloseActiveTCP() {
	s.mu.Lock()
	conns := make([]net.Conn, 0, len(s.activeTCP))
	for c := range s.activeTCP {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

func (s *Server) acceptTCPLoop() {
	defer s.wg.Done()

	for {
		conn, err := s.tcpLn.Accept()
		if err != nil {
			if s.closing.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			s.cfg.Logger.Warn("tcp accept error", "error", err)
			continue
		}

		select {
		case s.sem <- struct{}{}:
		default:
			s.metrics.rejectedTCPConns.Add(1)
			_ = conn.Close()
			continue
		}

		s.trackConn(conn, true)
		s.metrics.totalTCPConns.Add(1)
		s.metrics.activeTCPConns.Add(1)

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				<-s.sem
				s.metrics.activeTCPConns.Add(-1)
				s.trackConn(c, false)
				_ = c.Close()
			}()
			s.handleTCPConn(c)
		}(conn)
	}
}

func (s *Server) trackConn(c net.Conn, add bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if add {
		s.activeTCP[c] = struct{}{}
	} else {
		delete(s.activeTCP, c)
	}
}

func (s *Server) handleTCPConn(conn net.Conn) {
	bufPtr := s.bufPool.Get().(*[]byte)
	defer s.bufPool.Put(bufPtr)
	buf := *bufPtr

	var sessionEchoed int64

	for {
		if s.cfg.ReadTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(s.cfg.ReadTimeout))
		}

		n, readErr := conn.Read(buf)
		if n > 0 {
			toWrite := buf[:n]
			limitReached := false
			if s.cfg.MaxSessionBytes > 0 {
				remaining := s.cfg.MaxSessionBytes - sessionEchoed
				if int64(len(toWrite)) >= remaining {
					toWrite = toWrite[:remaining]
					limitReached = true
				}
			}

			if len(toWrite) > 0 {
				if err := s.writeFull(conn, toWrite); err != nil {
					s.metrics.writeErrors.Add(1)
					return
				}
				sessionEchoed += int64(len(toWrite))
				s.metrics.tcpBytesEchoed.Add(uint64(len(toWrite)))
			}

			if limitReached {
				return
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if tcpConn, ok := conn.(*net.TCPConn); ok {
					_ = tcpConn.CloseWrite()
				}
				return
			}
			if !s.closing.Load() && !errors.Is(readErr, net.ErrClosed) {
				s.metrics.readErrors.Add(1)
			}
			return
		}
	}
}

func (s *Server) writeFull(conn net.Conn, data []byte) error {
	offset := 0
	for offset < len(data) {
		if s.cfg.WriteTimeout > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
		}
		w, err := conn.Write(data[offset:])
		offset += w
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) serveUDPLoop() {
	defer s.wg.Done()

	bufPtr := s.udpBufPool.Get().(*[]byte)
	defer s.udpBufPool.Put(bufPtr)
	buf := *bufPtr

	for {
		n, peer, err := s.udpConn.ReadFrom(buf)
		if err != nil {
			if s.closing.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			s.metrics.readErrors.Add(1)
			continue
		}

		if s.cfg.WriteTimeout > 0 {
			_ = s.udpConn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
		}
		w, writeErr := s.udpConn.WriteTo(buf[:n], peer)
		if writeErr != nil {
			if !s.closing.Load() && !errors.Is(writeErr, net.ErrClosed) {
				s.metrics.writeErrors.Add(1)
			}
			continue
		}
		s.metrics.udpPacketsEchoed.Add(1)
		s.metrics.udpBytesEchoed.Add(uint64(w))
	}
}
