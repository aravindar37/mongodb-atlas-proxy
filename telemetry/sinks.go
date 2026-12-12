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
// <path>.1, the older files move up by one (<path>.1 to <path>.2 and so on) and a new file is started. keep files are
// kept besides the current one; the oldest is deleted. With keep 0 the full file is deleted. At most
// (keep+1) x maxBytes of disk are used. maxBytes 0 means that the file is never rotated.
type NDJSONSink struct {
	mu       sync.Mutex
	path     string
	f        *os.File
	size     int64
	maxBytes int64
	keep     int
}

// Limits of the retention settings.
const (
	MaxNDJSONMB   = 100000 // 100 GB for one file
	MaxNDJSONKeep = 1000
)

// DefaultNDJSONMB and DefaultNDJSONKeep are what a deployment gets when it sets nothing: 100 MB, one older file.
const (
	DefaultNDJSONMB   = 100
	DefaultNDJSONKeep = 1
)

// NewNDJSONSink opens the file. maxMB is the size at which it is rotated (0: never) and keep how many rotated files
// are kept.
func NewNDJSONSink(path string, maxMB, keep int) (*NDJSONSink, error) {
	if maxMB < 0 || maxMB > MaxNDJSONMB {
		return nil, fmt.Errorf("the telemetry file size must be 0 to %d MB, not %d", MaxNDJSONMB, maxMB)
	}
	if keep < 0 || keep > MaxNDJSONKeep {
		return nil, fmt.Errorf("the number of old telemetry files to keep must be 0 to %d, not %d", MaxNDJSONKeep, keep)
	}
	s := &NDJSONSink{path: path, maxBytes: int64(maxMB) * 1024 * 1024, keep: keep}
	if path == "-" {
		s.f = os.Stdout
		return s, nil
	}
	if err := s.open(); err != nil {
		return nil, err
	}
	return s, nil
}

// rotate moves the full file aside, keeping s.keep older files, and starts a new one.
func (s *NDJSONSink) rotate() error {
	_ = s.f.Close()
	if s.keep <= 0 {
		_ = os.Remove(s.path)
	} else {
		_ = os.Remove(fmt.Sprintf("%s.%d", s.path, s.keep))
		for i := s.keep - 1; i >= 1; i-- {
			_ = os.Rename(fmt.Sprintf("%s.%d", s.path, i), fmt.Sprintf("%s.%d", s.path, i+1))
		}
		_ = os.Rename(s.path, s.path+".1")
	}
	s.size = 0
	return s.open()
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
		if err := s.rotate(); err != nil {
			s.f = nil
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
