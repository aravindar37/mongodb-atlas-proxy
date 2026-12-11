// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package telemetry

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"

	"go.uber.org/zap"
)

// Sink receives finished telemetry records. kind is "window" or "request"; line is one JSON document.
type Sink interface {
	Name() string
	Write(kind string, line []byte) error
	Close()
}

// LogSink writes each record as one JSON log line through the proxy's logger (message "telemetry").
type LogSink struct{ log *zap.Logger }

func NewLogSink(log *zap.Logger) *LogSink { return &LogSink{log: log} }
func (s *LogSink) Name() string           { return "log" }
func (s *LogSink) Close()                 {}
func (s *LogSink) Write(kind string, line []byte) error {
	s.log.Info("telemetry", zap.String("event", kind), zap.Any("record", json.RawMessage(line)))
	return nil
}

// NDJSONSink appends one JSON document per line to a file ("-" is stdout). When the file passes maxBytes it is moved to
// <path>.1 (replacing the previous one) and a new file is started.
type NDJSONSink struct {
	mu       sync.Mutex
	path     string
	f        *os.File
	size     int64
	maxBytes int64
}

func NewNDJSONSink(path string, maxMB int) (*NDJSONSink, error) {
	s := &NDJSONSink{path: path, maxBytes: int64(maxMB) * 1024 * 1024}
	if path == "-" {
		s.f = os.Stdout
		return s, nil
	}
	if err := s.open(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *NDJSONSink) open() error {
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err == nil {
		s.size = st.Size()
	}
	s.f = f
	return nil
}

func (s *NDJSONSink) Name() string { return "ndjson" }

func (s *NDJSONSink) Write(kind string, line []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return fmt.Errorf("closed")
	}
	if s.path != "-" && s.maxBytes > 0 && s.size+int64(len(line))+1 > s.maxBytes {
		_ = s.f.Close()
		_ = os.Rename(s.path, s.path+".1")
		s.size = 0
		if err := s.open(); err != nil {
			return err
		}
	}
	n, err := s.f.Write(append(line, '\n'))
	s.size += int64(n)
	return err
}

func (s *NDJSONSink) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f != nil && s.path != "-" {
		_ = s.f.Close()
	}
	s.f = nil
}

// Hub fans records out to live subscribers (server-sent events). A slow subscriber loses records; it never blocks.
type Hub struct {
	mu   sync.Mutex
	subs map[chan []byte]struct{}
}

func NewHub() *Hub { return &Hub{subs: make(map[chan []byte]struct{})} }

func (h *Hub) Subscribe() (ch chan []byte, cancel func()) {
	ch = make(chan []byte, 256)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.subs, ch)
		h.mu.Unlock()
	}
}

func (h *Hub) Publish(line []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		select {
		case ch <- line:
		default:
		}
	}
}

func (h *Hub) Subscribers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}
