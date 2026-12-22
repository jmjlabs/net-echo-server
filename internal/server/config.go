package server

import (
	"errors"
	"io"
	"log/slog"
	"time"
)

const (
	defaultMaxConns     = 1024
	defaultBufferSize   = 32 * 1024
	maxUDPDatagramBytes = 65535
)

// Config defines operational parameters for the dual-stack RFC 862 echo server.
type Config struct {
	TCPAddr         string
	UDPAddr         string
	MaxConns        int
	BufferSize      int
	MaxSessionBytes int64
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	Logger          *slog.Logger
}

func (c *Config) normalize() error {
	if c.TCPAddr == "" && c.UDPAddr == "" {
		return errors.New("at least one of TCPAddr or UDPAddr must be configured")
	}
	if c.MaxConns < 0 {
		return errors.New("MaxConns cannot be negative")
	}
	if c.MaxConns == 0 {
		c.MaxConns = defaultMaxConns
	}
	if c.BufferSize < 0 {
		return errors.New("BufferSize cannot be negative")
	}
	if c.BufferSize == 0 {
		c.BufferSize = defaultBufferSize
	}
	if c.MaxSessionBytes < 0 {
		return errors.New("MaxSessionBytes cannot be negative")
	}
	if c.ReadTimeout < 0 || c.WriteTimeout < 0 {
		return errors.New("timeouts cannot be negative")
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return nil
}
