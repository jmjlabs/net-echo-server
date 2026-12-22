package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func TestConfigValidation(t *testing.T) {
	_, err := New(Config{})
	if err == nil {
		t.Fatal("expected error when both TCPAddr and UDPAddr are empty")
	}

	_, err = New(Config{TCPAddr: "127.0.0.1:0", MaxConns: -1})
	if err == nil {
		t.Fatal("expected error for negative MaxConns")
	}

	_, err = New(Config{TCPAddr: "127.0.0.1:0", BufferSize: -4})
	if err == nil {
		t.Fatal("expected error for negative BufferSize")
	}

	_, err = New(Config{TCPAddr: "127.0.0.1:0", ReadTimeout: -time.Second})
	if err == nil {
		t.Fatal("expected error for negative ReadTimeout")
	}
}

func TestTCPEchoConcurrentAndBinary(t *testing.T) {
	srv, err := New(Config{
		TCPAddr:      "127.0.0.1:0",
		MaxConns:     32,
		BufferSize:   1024,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	const clients = 16
	const payloadLen = 12 * 1024

	var wg sync.WaitGroup
	errCh := make(chan error, clients)

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload := make([]byte, payloadLen)
			if _, err := rand.Read(payload); err != nil {
				errCh <- err
				return
			}

			conn, err := net.Dial("tcp", srv.TCPAddr())
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()

			go func() {
				_, _ = conn.Write(payload)
				if tc, ok := conn.(*net.TCPConn); ok {
					_ = tc.CloseWrite()
				}
			}()

			got, err := io.ReadAll(conn)
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(got, payload) {
				errCh <- errors.New("echoed payload mismatch")
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("worker error: %v", err)
	}

	m := srv.Metrics()
	expectedBytes := uint64(clients * payloadLen)
	if m.TCPBytesEchoed != expectedBytes {
		t.Fatalf("expected %d echoed bytes, got %d", expectedBytes, m.TCPBytesEchoed)
	}
}

func TestTCPMaxConnsLimit(t *testing.T) {
	srv, err := New(Config{
		TCPAddr:     "127.0.0.1:0",
		MaxConns:    2,
		ReadTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	c1, err := net.Dial("tcp", srv.TCPAddr())
	if err != nil {
		t.Fatalf("dial 1: %v", err)
	}
	defer c1.Close()

	c2, err := net.Dial("tcp", srv.TCPAddr())
	if err != nil {
		t.Fatalf("dial 2: %v", err)
	}
	defer c2.Close()

	for _, c := range []net.Conn{c1, c2} {
		if _, err := c.Write([]byte("ping")); err != nil {
			t.Fatalf("write: %v", err)
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(c, buf); err != nil {
			t.Fatalf("read: %v", err)
		}
	}

	c3, err := net.Dial("tcp", srv.TCPAddr())
	if err == nil {
		defer c3.Close()
		_ = c3.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		buf := make([]byte, 8)
		_, readErr := c3.Read(buf)
		if readErr == nil {
			t.Fatal("expected third connection over MaxConns to be closed by server")
		}
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if srv.Metrics().RejectedTCPConns >= 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected RejectedTCPConns >= 1, got %d", srv.Metrics().RejectedTCPConns)
}

func TestTCPMaxSessionBytesAndIdleTimeout(t *testing.T) {
	srv, err := New(Config{
		TCPAddr:         "127.0.0.1:0",
		MaxSessionBytes: 10,
		ReadTimeout:     150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	conn, err := net.Dial("tcp", srv.TCPAddr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	_, _ = conn.Write([]byte("0123456789ABCDEF"))
	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != "0123456789" {
		t.Fatalf("expected capped 10-byte echo, got %q", string(got))
	}

	idleConn, err := net.Dial("tcp", srv.TCPAddr())
	if err != nil {
		t.Fatalf("dial idle: %v", err)
	}
	defer idleConn.Close()

	_ = idleConn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 4)
	_, err = idleConn.Read(buf)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after idle read timeout, got %v", err)
	}
}

func TestUDPEchoDatagramBoundaries(t *testing.T) {
	srv, err := New(Config{
		UDPAddr:      "127.0.0.1:0",
		WriteTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	client, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	defer client.Close()

	dst, err := net.ResolveUDPAddr("udp", srv.UDPAddr())
	if err != nil {
		t.Fatalf("ResolveUDPAddr: %v", err)
	}

	messages := [][]byte{
		[]byte("frame-alpha"),
		{0x00, 0xff, 0x10, 0x20},
		bytes.Repeat([]byte("Z"), 2048),
	}

	buf := make([]byte, 4096)
	for _, msg := range messages {
		if _, err := client.WriteTo(msg, dst); err != nil {
			t.Fatalf("WriteTo: %v", err)
		}
		_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, _, err := client.ReadFrom(buf)
		if err != nil {
			t.Fatalf("ReadFrom: %v", err)
		}
		if !bytes.Equal(buf[:n], msg) {
			t.Fatalf("datagram mismatch: got %d bytes, want %d", n, len(msg))
		}
	}

	if srv.Metrics().UDPPacketsEchoed != uint64(len(messages)) {
		t.Fatalf("expected %d UDP packets, got %d", len(messages), srv.Metrics().UDPPacketsEchoed)
	}
}

func TestShutdownDeadlineForcesActiveClose(t *testing.T) {
	srv, err := New(Config{
		TCPAddr:     "127.0.0.1:0",
		ReadTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	conn, err := net.Dial("tcp", srv.TCPAddr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	_, _ = conn.Write([]byte("hi"))
	reply := make([]byte, 2)
	_, _ = io.ReadFull(conn, reply)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()

	err = srv.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}
