// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package server

import (
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/telemetry"
)

// Message size limits. The proxy tells clients that maxMessageSizeBytes is 48,000,000 (as MongoDB does); this is where it
// is enforced. 16 is the size of a wire protocol header.
const (
	DefaultMaxMessageBytes = 48000000
	minMessageBytes        = 16
	// smallMessage is the size up to which a message gets no read or write deadline of its own: it holds little memory
	// and is sent in one or two packets. Larger ones must arrive, and be accepted by the client, within the timeouts.
	smallMessage = 4096
	// maxRetainedBuffer is the largest read buffer a connection keeps between requests; bigger ones are released.
	maxRetainedBuffer = 1 << 20
	tlsHandshakeLimit = 10 * time.Second
)

// Limits bound what one client, or all clients together, can ask of the proxy. A zero value of a limit that is a count or
// a time means "no limit"; DefaultLimits has the values the proxy uses when nothing is configured.
type Limits struct {
	MaxMessageBytes     int           // largest wire message accepted (checked before any buffer is allocated)
	MaxConnections      int           // open client connections per listener
	MaxConnectionsPerIP int           // open client connections per source address and listener
	MessageTimeout      time.Duration // time to receive the rest of a message once its first bytes have arrived
	IdleTimeout         time.Duration // time a connection may wait for its next message (0: no limit)
	WriteTimeout        time.Duration // time to write one reply to the client
	AllowedNets         []*net.IPNet  // when not empty, only these source addresses may connect
}

// DefaultLimits are the limits of a proxy that has not been configured otherwise.
func DefaultLimits() Limits {
	return Limits{
		MaxMessageBytes: DefaultMaxMessageBytes,
		MaxConnections:  10000,
		MessageTimeout:  60 * time.Second,
		WriteTimeout:    60 * time.Second,
	}
}

func (l Limits) allowed(ip net.IP) bool {
	if len(l.AllowedNets) == 0 || ip == nil { // no list, or a unix socket (protected by its file permissions)
		return true
	}
	for _, n := range l.AllowedNets {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// Security is what the proxy requires of its clients and how it limits them.
type Security struct {
	Limits Limits

	// TLS, when not nil, makes every listener speak TLS. With ClientAuth set to RequireAndVerifyClientCert the clients
	// must present a certificate that the CA in ClientCAs signed.
	TLS *tls.Config
	// MTLSIdentity takes the identity of a connection from the common name of its client certificate. Needs TLS with
	// RequireAndVerifyClientCert.
	MTLSIdentity bool
	// Users, when not nil, requires a SCRAM-SHA-256 login (unless the connection already has an identity from its
	// certificate). The user name is the app name.
	Users *auth.Store
	// EnforceDB lets an authenticated app use only its own databases (Policy) and a short list of admin commands.
	EnforceDB bool
	Policy    *auth.Policy

	// AuthFailDelay is how long a failed login is held before the reply, and MaxAuthFailures how many a connection may
	// have before it is closed.
	AuthFailDelay   time.Duration
	MaxAuthFailures int
}

// DefaultAuthFailDelay and DefaultMaxAuthFailures slow down guessing of passwords.
const (
	DefaultAuthFailDelay   = 250 * time.Millisecond
	DefaultMaxAuthFailures = 5
)

// authRequired reports whether a connection must have an identity before it may send commands.
func (s *Security) authRequired() bool {
	return s != nil && (s.Users != nil || s.MTLSIdentity)
}

// needsInfo reports whether requests must be classified even when telemetry is off.
func (s *Security) needsInfo() bool {
	return s.authRequired()
}

func (s *Security) mechanisms() []string {
	if s != nil && s.Users != nil {
		return []string{auth.Mechanism}
	}
	return nil
}

// Validate checks that the settings fit together.
func (s *Security) Validate() error {
	if s.Limits.MaxMessageBytes != 0 && (s.Limits.MaxMessageBytes < minMessageBytes || s.Limits.MaxMessageBytes > 1<<30) {
		return errors.New("max message size must be between 16 bytes and 1 GiB")
	}
	if s.MTLSIdentity && (s.TLS == nil || s.TLS.ClientAuth != tls.RequireAndVerifyClientCert) {
		return errors.New("identity from the client certificate needs TLS with required and verified client certificates")
	}
	if s.EnforceDB && !s.authRequired() {
		return errors.New("enforcing databases needs authentication (a users file or client certificate identity)")
	}
	return nil
}

// logLimiter lets at most max messages through per interval, so that a client that misbehaves in a loop cannot fill the
// log. Allow also reports how many messages were held back since the last one that was let through.
type logLimiter struct {
	max   int
	every time.Duration

	mu         sync.Mutex
	start      time.Time
	n          int
	suppressed int
}

func (l *logLimiter) Allow() (ok bool, suppressed int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if l.start.IsZero() || now.Sub(l.start) >= l.every {
		suppressed = l.suppressed
		l.start, l.n, l.suppressed = now, 0, 0
	}
	if l.n < l.max {
		l.n++
		return true, suppressed
	}
	l.suppressed++
	return false, 0
}

// connTracker counts open connections of a listener, in total and per source address.
type connTracker struct {
	mu    sync.Mutex
	total int
	perIP map[string]int
}

func newConnTracker() *connTracker { return &connTracker{perIP: map[string]int{}} }

// acquire reserves a connection slot. It returns "" on success or the rejection reason (a telemetry Reject constant).
func (t *connTracker) acquire(ip string, maxTotal, maxPerIP int) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if maxTotal > 0 && t.total >= maxTotal {
		return telemetry.RejectMaxConns
	}
	if maxPerIP > 0 && ip != "" && t.perIP[ip] >= maxPerIP {
		return telemetry.RejectMaxConnsIP
	}
	t.total++
	if ip != "" {
		t.perIP[ip]++
	}
	return ""
}

func (t *connTracker) release(ip string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.total--
	if ip != "" {
		if t.perIP[ip]--; t.perIP[ip] <= 0 {
			delete(t.perIP, ip)
		}
	}
}

// sourceIP returns the address a connection came from, or nil for a unix socket.
func sourceIP(c net.Conn) net.IP {
	if a, ok := c.RemoteAddr().(*net.TCPAddr); ok {
		return a.IP
	}
	return nil
}
