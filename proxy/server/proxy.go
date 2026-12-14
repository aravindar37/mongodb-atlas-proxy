// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package server

import (
	"crypto/tls"
	"fmt"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/mongo"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/telemetry"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/throttle"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/util"
)

const restartSleep = 1 * time.Second

type MongoLookup func(address string) *mongo.Mongo

type Proxy struct {
	log    *zap.Logger
	statsd *statsd.Client

	network string
	address string
	unlink  bool
	label   string

	mongoLookup MongoLookup
	dynamic     *Dynamic

	tel *Telemetry
	sec *Security
	thr *throttle.Manager

	quit chan interface{}
	kill chan interface{}
}

func NewProxy(log *zap.Logger, sd *statsd.Client, label, network, address string, unlink bool, mongoLookup MongoLookup, dynamic *Dynamic) (*Proxy, error) {
	if label != "" {
		log = log.With(zap.String("cluster", label))

		var err error
		sd, err = util.StatsdWithTags(sd, []string{fmt.Sprintf("cluster:%s", label)})
		if err != nil {
			return nil, err
		}
	}
	return &Proxy{
		log:    log,
		statsd: sd,

		network: network,
		address: address,
		unlink:  unlink,
		label:   label,

		mongoLookup: mongoLookup,
		dynamic:     dynamic,

		quit: make(chan interface{}),
		kill: make(chan interface{}),
	}, nil
}

// SetTelemetry turns on per-app telemetry for this proxy. Call before Run.
func (p *Proxy) SetTelemetry(t *Telemetry) {
	p.tel = t
}

// SetThrottle puts the limiter in front of the requests of this proxy. Call before Run. The limiter needs the telemetry
// of the proxy (it names the apps), and does nothing until its configuration enables it.
func (p *Proxy) SetThrottle(m *throttle.Manager) { p.thr = m }

// SetSecurity sets the limits and the authentication rules of this proxy. Call before Run. Without it the proxy uses
// DefaultLimits and accepts any client.
func (p *Proxy) SetSecurity(s *Security) error {
	if s != nil {
		if err := s.Validate(); err != nil {
			return err
		}
	}
	p.sec = s
	return nil
}

func (p *Proxy) Run() error {
	return p.run()
}

func (p *Proxy) Shutdown() {
	defer func() {
		_ = recover() // "close of closed channel" panic if Shutdown() was already called
	}()
	close(p.quit)
}

func (p *Proxy) Kill() {
	p.Shutdown()

	defer func() {
		_ = recover() // "close of closed channel" panic if Kill() was already called
	}()
	close(p.kill)
}

func (p *Proxy) run() error {
	defer func() {
		if r := recover(); r != nil {
			p.log.Error("Crashed", zap.String("panic", fmt.Sprintf("%v", r)), zap.String("stack", string(debug.Stack())))

			time.Sleep(restartSleep)

			p.log.Info("Restarting", zap.Duration("sleep", restartSleep))
			go func() {
				err := p.run()
				if err != nil {
					p.log.Error("Error restarting", zap.Error(err))
				}
			}()
		}
	}()

	return p.listen()
}

func (p *Proxy) listen() error {
	if strings.Contains(p.network, "unix") {
		oldUmask := syscall.Umask(0)
		defer syscall.Umask(oldUmask)
		if p.unlink {
			_ = syscall.Unlink(p.address)
		}
	}

	l, err := net.Listen(p.network, p.address)
	if err != nil {
		return err
	}
	defer func() {
		_ = l.Close()
	}()
	go func() {
		<-p.quit
		err := l.Close()
		if err != nil {
			p.log.Info("Error closing listener", zap.Error(err))
		}
	}()

	p.accept(l)
	return nil
}

func (p *Proxy) accept(l net.Listener) {
	var wg sync.WaitGroup
	defer func() {
		p.log.Info("Waiting for open connections")
		wg.Wait()
	}()

	opened, closed := util.StatsdBackgroundGauge(p.statsd, "open_connections", []string{})

	sec := p.sec
	if sec == nil {
		sec = &Security{Limits: DefaultLimits()}
	}
	tracker := newConnTracker()
	refusedLog := &logLimiter{max: 5, every: 10 * time.Second}
	refuse := func(c net.Conn, reason string) {
		if p.tel != nil {
			p.tel.Rec.Reject(reason)
		}
		if ok, suppressed := refusedLog.Allow(); ok {
			p.log.Warn("Connection refused", zap.String("reason", reason), zap.String("remote_address", c.RemoteAddr().String()), zap.Int("suppressed", suppressed))
		}
		_ = c.Close()
	}

	for {
		c, err := l.Accept()
		if err != nil {
			select {
			case <-p.quit:
				return
			default:
				p.log.Error("Failed to accept incoming connection", zap.Error(err))
				continue
			}
		}

		ip := sourceIP(c)
		if !sec.Limits.allowed(ip) {
			refuse(c, telemetry.RejectNotAllowed)
			continue
		}
		ipKey := ""
		if ip != nil {
			ipKey = ip.String()
		}
		if reason := tracker.acquire(ipKey, sec.Limits.MaxConnections, sec.Limits.MaxConnectionsPerIP); reason != "" {
			refuse(c, reason)
			continue
		}

		log := p.log
		remoteAddr := c.RemoteAddr().String()
		if remoteAddr != "" {
			log = p.log.With(zap.String("remote_address", remoteAddr))
		}

		done := make(chan interface{})

		wg.Add(1)
		opened("connection_opened", []string{})
		go func() {
			defer func() {
				tracker.release(ipKey)
				close(done)
				wg.Done()
				closed("connection_closed", []string{})
			}()

			conn := c
			if sec.TLS != nil {
				tc := tls.Server(c, sec.TLS)
				_ = tc.SetDeadline(time.Now().Add(tlsHandshakeLimit))
				if err := tc.Handshake(); err != nil {
					if p.tel != nil {
						p.tel.Rec.Reject(telemetry.RejectTLS)
					}
					if ok, suppressed := refusedLog.Allow(); ok {
						log.Warn("TLS handshake failed", zap.Error(err), zap.Int("suppressed", suppressed))
					}
					_ = c.Close()
					return
				}
				_ = tc.SetDeadline(time.Time{})
				conn = tc
			}

			log.Info("Accept")
			handleConnection(log, p.statsd, p.address, conn, p.mongoLookup, p.dynamic, p.kill, p.tel, p.label, sec, p.thr)

			_ = conn.Close()
			log.Info("Close")
		}()

		go func() {
			select {
			case <-done:
				// closed
			case <-p.kill:
				err := c.Close()
				if err == nil {
					log.Warn("Force closed connection")
				}
			}
		}()
	}
}
