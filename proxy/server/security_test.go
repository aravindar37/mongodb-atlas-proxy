// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
	mdbap "github.com/aravindar37/mongodb-atlas-proxy/proxy/mongo"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/telemetry"
)

// startSecureProxy starts a proxy with the given security settings in front of the test MongoDB.
func startSecureProxy(t *testing.T, rec *telemetry.Recorder, sec *Security) int {
	t.Helper()
	sd, err := statsd.New("localhost:8125")
	assert.Nil(t, err)
	upstream, err := mdbap.Connect(zap.NewNop(), sd, options.Client().ApplyURI(upstreamURI()), false)
	assert.Nil(t, err)
	lookup := func(address string) *mdbap.Mongo { return upstream }
	d, err := NewDynamic("", zap.NewNop())
	assert.Nil(t, err)

	port := freePort(t)
	p, err := NewProxy(zap.NewNop(), sd, "test-cluster", "tcp4", fmt.Sprintf("127.0.0.1:%d", port), false, lookup, d)
	assert.Nil(t, err)
	p.SetTelemetry(&Telemetry{Rec: rec, DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"})
	assert.Nil(t, p.SetSecurity(sec))
	go func() { _ = p.Run() }()
	t.Cleanup(func() { p.Shutdown() })
	waitListening(t, port)
	return port
}

func newRec() *telemetry.Recorder {
	return telemetry.New(zap.NewNop(), telemetry.Options{Enabled: true, Level: telemetry.LevelCounts, Window: time.Hour})
}

func rejected(rec *telemetry.Recorder, reason string) int64 {
	m, _ := rec.Status()["rejected"].(map[string]int64)
	return m[reason]
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	assert.Eventually(t, cond, 5*time.Second, 20*time.Millisecond, msg)
}

// closedByPeer reports whether the proxy closes the connection within the wait, by reading until EOF or an error.
func closedByPeer(c net.Conn, wait time.Duration) bool {
	_ = c.SetReadDeadline(time.Now().Add(wait))
	_, err := c.Read(make([]byte, 1))
	if err == io.EOF {
		return true
	}
	ne, ok := err.(net.Error)
	return !ok || !ne.Timeout() // a reset also counts; only a timeout means it is still open
}

// probeReleased waits for the connection that startSecureProxy makes to see that the listener works to be closed on the
// proxy's side, so that tests with a connection limit of one or two start from zero open connections.
func probeReleased() { time.Sleep(300 * time.Millisecond) }

func dial(t *testing.T, port int) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp4", fmt.Sprintf("127.0.0.1:%d", port), 2*time.Second)
	assert.Nil(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// ---- listener hardening ----

func TestMessageLengthIsCheckedBeforeAllocation(t *testing.T) {
	rec := newRec()
	port := startSecureProxy(t, rec, &Security{Limits: DefaultLimits()})
	for _, size := range []uint32{0, 4, 15, 0x7fffffff, 0xffffffff, DefaultMaxMessageBytes + 1} {
		c := dial(t, port)
		var hdr [4]byte
		binary.LittleEndian.PutUint32(hdr[:], size)
		_, err := c.Write(hdr[:])
		assert.Nil(t, err)
		assert.True(t, closedByPeer(c, 2*time.Second), "length %d", size)
	}
	eventually(t, func() bool { return rejected(rec, telemetry.RejectMessageSize) == 6 }, "six bad lengths are counted")

	// a normal request still works afterwards
	client, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port))
	assert.Nil(t, err)
	defer func() { _ = client.Disconnect(ctx) }()
	assert.Nil(t, client.Ping(ctx, nil))
}

func TestHalfSentMessageTimesOut(t *testing.T) {
	rec := newRec()
	lim := DefaultLimits()
	lim.MessageTimeout = 300 * time.Millisecond
	port := startSecureProxy(t, rec, &Security{Limits: lim})
	c := dial(t, port)
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], 100000) // announces 100,000 bytes, sends none of the rest
	_, _ = c.Write(hdr[:])
	start := time.Now()
	assert.True(t, closedByPeer(c, 3*time.Second))
	assert.True(t, time.Since(start) < 2*time.Second, "closed soon after the message timeout")
	eventually(t, func() bool { return rejected(rec, telemetry.RejectMsgTimeout) == 1 }, "counted")
}

func TestIdleConnectionIsClosed(t *testing.T) {
	rec := newRec()
	lim := DefaultLimits()
	lim.IdleTimeout = 300 * time.Millisecond
	port := startSecureProxy(t, rec, &Security{Limits: lim})
	c := dial(t, port)
	assert.True(t, closedByPeer(c, 3*time.Second))
	eventually(t, func() bool { return rejected(rec, telemetry.RejectIdleTimeout) == 1 }, "counted")

	// a connection that keeps talking is not idle: the timeout restarts with every request
	client, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port))
	assert.Nil(t, err)
	defer func() { _ = client.Disconnect(ctx) }()
	for i := 0; i < 4; i++ {
		assert.Nil(t, client.Ping(ctx, nil))
		time.Sleep(100 * time.Millisecond)
	}
}

func TestConnectionLimits(t *testing.T) {
	rec := newRec()
	lim := DefaultLimits()
	lim.MaxConnections = 2
	port := startSecureProxy(t, rec, &Security{Limits: lim})
	probeReleased()
	a, b, c := dial(t, port), dial(t, port), dial(t, port)
	assert.True(t, closedByPeer(c, 2*time.Second), "the third connection is refused")
	assert.False(t, closedByPeer(a, 200*time.Millisecond))
	assert.False(t, closedByPeer(b, 200*time.Millisecond))
	eventually(t, func() bool { return rejected(rec, telemetry.RejectMaxConns) == 1 }, "counted")

	_ = a.Close() // a slot is free again
	eventually(t, func() bool {
		d := dial(t, port)
		return !closedByPeer(d, 300*time.Millisecond)
	}, "a slot is released when a connection ends")

	rec2 := newRec()
	lim = DefaultLimits()
	lim.MaxConnectionsPerIP = 1
	port2 := startSecureProxy(t, rec2, &Security{Limits: lim})
	probeReleased()
	first := dial(t, port2)
	second := dial(t, port2)
	assert.True(t, closedByPeer(second, 2*time.Second))
	assert.False(t, closedByPeer(first, 200*time.Millisecond))
	eventually(t, func() bool { return rejected(rec2, telemetry.RejectMaxConnsIP) == 1 }, "counted")
}

func TestSourceAllowList(t *testing.T) {
	rec := newRec()
	lim := DefaultLimits()
	_, other, _ := net.ParseCIDR("10.99.0.0/16")
	lim.AllowedNets = []*net.IPNet{other}
	port := startSecureProxy(t, rec, &Security{Limits: lim})
	assert.True(t, closedByPeer(dial(t, port), 2*time.Second), "127.0.0.1 is not on the list")
	// (the helper that waits for the listener also makes one refused connection)
	eventually(t, func() bool { return rejected(rec, telemetry.RejectNotAllowed) >= 1 }, "counted")

	rec2 := newRec()
	_, loop, _ := net.ParseCIDR("127.0.0.0/8")
	lim.AllowedNets = []*net.IPNet{other, loop}
	port2 := startSecureProxy(t, rec2, &Security{Limits: lim})
	client, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port2))
	assert.Nil(t, err)
	defer func() { _ = client.Disconnect(ctx) }()
	assert.Nil(t, client.Ping(ctx, nil))
	assert.EqualValues(t, 0, rejected(rec2, telemetry.RejectNotAllowed))
}

func TestSecurityValidate(t *testing.T) {
	ok := Security{Limits: DefaultLimits()}
	assert.Nil(t, ok.Validate())
	bad := Security{Limits: DefaultLimits(), EnforceDB: true}
	assert.NotNil(t, bad.Validate(), "enforcing databases needs authentication")
	bad = Security{Limits: DefaultLimits(), MTLSIdentity: true}
	assert.NotNil(t, bad.Validate(), "certificate identity needs TLS")
	bad = Security{Limits: DefaultLimits(), MTLSIdentity: true, TLS: &tls.Config{ClientAuth: tls.VerifyClientCertIfGiven, MinVersion: tls.VersionTLS12}}
	assert.NotNil(t, bad.Validate(), "and required client certificates")
	bad = Security{Limits: Limits{MaxMessageBytes: 4}}
	assert.NotNil(t, bad.Validate())
}

// ---- authentication and identity ----

func writeUsers(t *testing.T, users map[string]string, dbs map[string][]string) *auth.Store {
	t.Helper()
	f := auth.File{Users: map[string]auth.UserEntry{}}
	for name, pw := range users {
		e, err := auth.NewEntry(pw, 4096, dbs[name])
		assert.Nil(t, err)
		f.Users[name] = e
	}
	path := filepath.Join(t.TempDir(), "users.json")
	b, _ := json.Marshal(f)
	assert.Nil(t, os.WriteFile(path, b, 0o600))
	s, err := auth.LoadStore(path)
	assert.Nil(t, err)
	return s
}

func scramClient(t *testing.T, port int, user, password string, extra ...*options.ClientOptions) (*mongo.Client, error) {
	t.Helper()
	opts := []*options.ClientOptions{options.Client().SetAuth(options.Credential{AuthMechanism: "SCRAM-SHA-256", AuthSource: "admin", Username: user, Password: password}).
		SetServerSelectionTimeout(10 * time.Second).SetConnectTimeout(10 * time.Second)}
	return mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port), append(opts, extra...)...)
}

func pingOK(c *mongo.Client) error {
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return c.Ping(pctx, nil)
}

func isUnauthorized(err error) bool {
	ce, ok := err.(mongo.CommandError)
	return ok && ce.Code == 13
}

func TestScramLoginIdentityAndDatabaseRules(t *testing.T) {
	rec := newRec()
	users := writeUsers(t, map[string]string{"app-0007": "seven-pw", "app-0008": "eight-pw", "app-0009": "nine-pw"},
		map[string][]string{"app-0009": {"app_0009", "shared_ref"}})
	sec := &Security{Limits: DefaultLimits(), Users: users, EnforceDB: true, Policy: &auth.Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"},
		MaxAuthFailures: 100}
	port := startSecureProxy(t, rec, sec)

	// a client that does not log in can ping, and nothing else
	anon, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port))
	assert.Nil(t, err)
	defer func() { _ = anon.Disconnect(ctx) }()
	assert.Nil(t, pingOK(anon))
	_, err = anon.Database("app_0007").Collection("c").InsertOne(ctx, bson.D{{Key: "a", Value: 1}})
	assert.True(t, isUnauthorized(err), "unauthenticated insert: %v", err)

	// app-0007 logs in, claims to be app-0008 in its appName, and is still app-0007
	c7, err := scramClient(t, port, "app-0007", "seven-pw", options.Client().SetAppName("app-0008"))
	assert.Nil(t, err)
	defer func() { _ = c7.Disconnect(ctx) }()
	assert.Nil(t, pingOK(c7))
	own := c7.Database("app_0007").Collection("things")
	_, _ = own.DeleteMany(ctx, bson.D{{}})
	_, err = own.InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.Nil(t, err)
	var got bson.M
	assert.Nil(t, own.FindOne(ctx, bson.D{{Key: "n", Value: 1}}).Decode(&got))
	cur, err := own.Find(ctx, bson.D{}, options.Find().SetBatchSize(1)) // getMore too
	assert.Nil(t, err)
	assert.Nil(t, cur.Close(ctx))

	// another app's database, the admin database, other databases and cross-database aggregations are refused
	_, err = c7.Database("app_0008").Collection("things").InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.True(t, isUnauthorized(err), "other app's database: %v", err)
	_, err = c7.Database("app_0008").Collection("things").Find(ctx, bson.D{})
	assert.True(t, isUnauthorized(err), "find in another app's database: %v", err)
	_, err = c7.ListDatabaseNames(ctx, bson.D{})
	assert.True(t, isUnauthorized(err), "listDatabases: %v", err)
	err = c7.Database("admin").RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Err()
	assert.True(t, isUnauthorized(err), "serverStatus on admin: %v", err)
	err = c7.Database("config").RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Err()
	assert.True(t, isUnauthorized(err), "ping on config: %v", err)
	_, err = own.Aggregate(ctx, mongo.Pipeline{{{Key: "$merge", Value: bson.D{{Key: "into", Value: bson.D{{Key: "db", Value: "app_0008"}, {Key: "coll", Value: "stolen"}}}}}}})
	assert.True(t, isUnauthorized(err), "cross-database $merge: %v", err)
	err = c7.Database("app_0007").RunCommand(ctx, bson.D{{Key: "createUser", Value: "x"}, {Key: "pwd", Value: "y"}, {Key: "roles", Value: bson.A{}}}).Err()
	assert.True(t, isUnauthorized(err), "createUser: %v", err)
	// an aggregation inside the app's own database is fine
	cur, err = own.Aggregate(ctx, mongo.Pipeline{{{Key: "$match", Value: bson.D{{Key: "n", Value: 1}}}}})
	assert.Nil(t, err)
	assert.Nil(t, cur.Close(ctx))

	// a database listed for the user, and a wrong password
	c9, err := scramClient(t, port, "app-0009", "nine-pw")
	assert.Nil(t, err)
	defer func() { _ = c9.Disconnect(ctx) }()
	_, err = c9.Database("shared_ref").Collection("c").InsertOne(ctx, bson.D{{Key: "a", Value: 1}})
	assert.Nil(t, err, "listed database")
	_, err = c9.Database("app_0007").Collection("c").InsertOne(ctx, bson.D{{Key: "a", Value: 1}})
	assert.True(t, isUnauthorized(err))

	bad, err := scramClient(t, port, "app-0007", "wrong", options.Client().SetServerSelectionTimeout(3*time.Second))
	if err == nil {
		err = pingOK(bad)
		_ = bad.Disconnect(ctx)
	}
	assert.NotNil(t, err, "a wrong password does not log in")
	nobody, err := scramClient(t, port, "nobody", "x", options.Client().SetServerSelectionTimeout(3*time.Second))
	if err == nil {
		err = pingOK(nobody)
		_ = nobody.Disconnect(ctx)
	}
	assert.NotNil(t, err, "an unknown user does not log in")
	assert.GreaterOrEqual(t, rejected(rec, telemetry.RejectAuthFailed), int64(2))
	assert.GreaterOrEqual(t, rejected(rec, telemetry.RejectUnauthorized), int64(1))
	assert.GreaterOrEqual(t, rejected(rec, telemetry.RejectDBDenied), int64(5))

	// telemetry follows the identity, not the appName the client claimed
	settle(rec, "app-0007")
	s7, found := appStatus(rec, "app-0007")
	assert.True(t, found)
	assert.Greater(t, s7.Requests, int64(5))
	_, claimed := appStatus(rec, "app-0008")
	assert.False(t, claimed, "the claimed appName is not used by a logged-in connection")
	_, pre := appStatus(rec, "_unknown")
	assert.True(t, pre, "requests before the login are counted as _unknown")

	own2 := c7.Database("app_0007").Collection("things")
	_, _ = own2.DeleteMany(ctx, bson.D{{}})
}

func TestAppWithSeveralDatabases(t *testing.T) {
	rec := newRec()
	users := writeUsers(t, map[string]string{"app-0007": "seven-pw", "app-0008": "eight-pw"}, nil)
	policy := &auth.Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"}
	sec := &Security{Limits: DefaultLimits(), Users: users, EnforceDB: true, Policy: policy, MaxAuthFailures: 100}
	port := startSecureProxy(t, rec, sec)

	c7, err := scramClient(t, port, "app-0007", "seven-pw")
	assert.Nil(t, err)
	defer func() { _ = c7.Disconnect(ctx) }()
	main7 := c7.Database("app_0007").Collection("orders")
	reports := c7.Database("app_0007_reports").Collection("daily")
	// clean up straight at the upstream: through the proxy the app has lost the second database by the end of the test
	direct, err := mongo.Connect(ctx, options.Client().ApplyURI(upstreamURI()))
	assert.Nil(t, err)
	defer func() { _ = direct.Disconnect(ctx) }()
	cleanup := func() {
		_ = direct.Database("app_0007_reports").Drop(ctx)
		_, _ = direct.Database("app_0007").Collection("orders").DeleteMany(ctx, bson.D{{}})
	}
	cleanup()
	defer cleanup()
	_, err = main7.InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.Nil(t, err)

	// without an assignment the second database is not the app's
	_, err = reports.InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.True(t, isUnauthorized(err), "before the assignment: %v", err)

	// the assignment arrives with the dynamic configuration: the same connection may use the database from then on
	policy.SetDatabaseMap(map[string]string{"app_0007_reports": "app-0007"})
	_, err = reports.InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.Nil(t, err, "assigned database")

	// an aggregation of the app's own database may write into its other database
	cur, err := main7.Aggregate(ctx, mongo.Pipeline{{{Key: "$merge", Value: bson.D{{Key: "into", Value: bson.D{{Key: "db", Value: "app_0007_reports"}, {Key: "coll", Value: "merged"}}}}}}})
	assert.Nil(t, err, "$merge into an owned database")
	if cur != nil {
		_ = cur.Close(ctx)
	}
	n, err := c7.Database("app_0007_reports").Collection("merged").CountDocuments(ctx, bson.D{})
	assert.Nil(t, err)
	assert.EqualValues(t, 1, n, "the merged document arrived")

	// not another app's database, and not admin
	_, err = main7.Aggregate(ctx, mongo.Pipeline{{{Key: "$merge", Value: bson.D{{Key: "into", Value: bson.D{{Key: "db", Value: "app_0008"}, {Key: "coll", Value: "stolen"}}}}}}})
	assert.True(t, isUnauthorized(err), "$merge into another app's database: %v", err)
	_, err = main7.Aggregate(ctx, mongo.Pipeline{{{Key: "$out", Value: bson.D{{Key: "db", Value: "admin"}, {Key: "coll", Value: "x"}}}}})
	assert.True(t, isUnauthorized(err), "$out into admin: %v", err)

	// the assignment is taken away: the connection that used the database is refused at once (nothing stale is cached)
	policy.SetDatabaseMap(nil)
	_, err = reports.InsertOne(ctx, bson.D{{Key: "n", Value: 2}})
	assert.True(t, isUnauthorized(err), "after the assignment is removed: %v", err)
	_, err = main7.InsertOne(ctx, bson.D{{Key: "n", Value: 2}})
	assert.Nil(t, err, "the app's own database still works")
}

func TestFailedLoginsCloseTheConnection(t *testing.T) {
	rec := newRec()
	users := writeUsers(t, map[string]string{"app-0007": "seven-pw"}, nil)
	sec := &Security{Limits: DefaultLimits(), Users: users, MaxAuthFailures: 3, AuthFailDelay: 0}
	port := startSecureProxy(t, rec, sec)
	for i := 0; i < 3; i++ {
		c, err := scramClient(t, port, "app-0007", "wrong", options.Client().SetServerSelectionTimeout(2*time.Second))
		if err == nil {
			_ = pingOK(c)
			_ = c.Disconnect(ctx)
		}
	}
	assert.GreaterOrEqual(t, rejected(rec, telemetry.RejectAuthFailed), int64(3))
}

func TestAuthWithoutEnforcementOnlyChecksTheLogin(t *testing.T) {
	rec := newRec()
	users := writeUsers(t, map[string]string{"app-0007": "seven-pw"}, nil)
	port := startSecureProxy(t, rec, &Security{Limits: DefaultLimits(), Users: users})
	c, err := scramClient(t, port, "app-0007", "seven-pw")
	assert.Nil(t, err)
	defer func() { _ = c.Disconnect(ctx) }()
	col := c.Database("app_0008").Collection("things") // not its own database: allowed without -enforce-db
	_, err = col.InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.Nil(t, err)
	_, _ = col.DeleteMany(ctx, bson.D{{}})
}

// ---- TLS and client certificates ----

type pki struct {
	caPool     *x509.CertPool
	serverCert tls.Certificate
	ca         *x509.Certificate
	caKey      *ecdsa.PrivateKey
}

func newCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	assert.Nil(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	assert.Nil(t, err)
	cert, err := x509.ParseCertificate(der)
	assert.Nil(t, err)
	return cert, key
}

func issue(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, server bool) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	assert.Nil(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	if server {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		tmpl.DNSNames = []string{"localhost"}
	} else {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	assert.Nil(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func newPKI(t *testing.T) *pki {
	ca, key := newCA(t)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return &pki{caPool: pool, ca: ca, caKey: key, serverCert: issue(t, ca, key, "proxy", true)}
}

func tlsClient(t *testing.T, port int, cfg *tls.Config, extra ...*options.ClientOptions) (*mongo.Client, error) {
	t.Helper()
	opts := append([]*options.ClientOptions{options.Client().SetTLSConfig(cfg).SetServerSelectionTimeout(10 * time.Second).SetConnectTimeout(10 * time.Second)}, extra...)
	return mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port), opts...)
}

func TestTLSListener(t *testing.T) {
	rec := newRec()
	p := newPKI(t)
	port := startSecureProxy(t, rec, &Security{Limits: DefaultLimits(), TLS: &tls.Config{Certificates: []tls.Certificate{p.serverCert}, MinVersion: tls.VersionTLS12}})

	c, err := tlsClient(t, port, &tls.Config{RootCAs: p.caPool, MinVersion: tls.VersionTLS12})
	assert.Nil(t, err)
	defer func() { _ = c.Disconnect(ctx) }()
	assert.Nil(t, pingOK(c))
	col := c.Database("app_0042").Collection("tlsc")
	_, err = col.InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.Nil(t, err)
	_, _ = col.DeleteMany(ctx, bson.D{{}})

	// a client that does not use TLS cannot talk to a TLS listener
	plain, err := mongoConnect(fmt.Sprintf("mongodb://127.0.0.1:%d/test", port), options.Client().SetServerSelectionTimeout(2*time.Second))
	if err == nil {
		err = pingOK(plain)
		_ = plain.Disconnect(ctx)
	}
	assert.NotNil(t, err)
	eventually(t, func() bool { return rejected(rec, telemetry.RejectTLS) >= 1 }, "failed handshakes are counted")
}

func TestClientCertificateIdentity(t *testing.T) {
	rec := newRec()
	p := newPKI(t)
	sec := &Security{
		Limits:       DefaultLimits(),
		TLS:          &tls.Config{Certificates: []tls.Certificate{p.serverCert}, ClientCAs: p.caPool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12},
		MTLSIdentity: true, EnforceDB: true,
		Policy: &auth.Policy{DBPattern: regexp.MustCompile(`^app_(\d+)$`), DBTemplate: "app-$1"},
	}
	port := startSecureProxy(t, rec, sec)

	good := issue(t, p.ca, p.caKey, "app-0007", false)
	c, err := tlsClient(t, port, &tls.Config{RootCAs: p.caPool, Certificates: []tls.Certificate{good}, MinVersion: tls.VersionTLS12}, options.Client().SetAppName("app-0008"))
	assert.Nil(t, err)
	defer func() { _ = c.Disconnect(ctx) }()
	assert.Nil(t, pingOK(c))
	own := c.Database("app_0007").Collection("certc")
	_, err = own.InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.Nil(t, err)
	_, _ = own.DeleteMany(ctx, bson.D{{}})
	_, err = c.Database("app_0008").Collection("certc").InsertOne(ctx, bson.D{{Key: "n", Value: 1}})
	assert.True(t, isUnauthorized(err), "another app's database: %v", err)
	settle(rec, "app-0007")
	_, ok := appStatus(rec, "app-0007")
	assert.True(t, ok, "the app is named by the certificate")
	_, claimed := appStatus(rec, "app-0008")
	assert.False(t, claimed)

	// no certificate, and a certificate from another CA, cannot connect
	for name, cfg := range map[string]*tls.Config{
		"none": {RootCAs: p.caPool, MinVersion: tls.VersionTLS12},
		"other CA": func() *tls.Config {
			oca, ok := newCA(t)
			return &tls.Config{RootCAs: p.caPool, Certificates: []tls.Certificate{issue(t, oca, ok, "app-0007", false)}, MinVersion: tls.VersionTLS12}
		}(),
	} {
		bad, err := tlsClient(t, port, cfg, options.Client().SetServerSelectionTimeout(2*time.Second))
		if err == nil {
			err = pingOK(bad)
			_ = bad.Disconnect(ctx)
		}
		assert.NotNil(t, err, name)
	}
	eventually(t, func() bool { return rejected(rec, telemetry.RejectTLS) >= 2 }, "the failed handshakes are counted")
}

// a reply to a client that does not read it must not hold the connection for ever
func TestWriteTimeoutOnLargeReply(t *testing.T) {
	server, client := net.Pipe() // unbuffered: a write blocks until the other side reads
	defer func() { _ = client.Close() }()
	lim := DefaultLimits()
	lim.WriteTimeout = 150 * time.Millisecond
	c := &connection{conn: server, sec: &Security{Limits: lim}}
	start := time.Now()
	err := c.write(make([]byte, 3*smallMessage))
	assert.NotNil(t, err)
	assert.True(t, isTimeout(err), "%v", err)
	assert.True(t, time.Since(start) < 2*time.Second)
	assert.True(t, c.writeArmed)
}

func TestSuccessfulLoginIsNotCountedAsAnError(t *testing.T) {
	rec := newRec()
	users := writeUsers(t, map[string]string{"app-0007": "seven-pw"}, nil)
	port := startSecureProxy(t, rec, &Security{Limits: DefaultLimits(), Users: users})
	c, err := scramClient(t, port, "app-0007", "seven-pw")
	assert.Nil(t, err)
	defer func() { _ = c.Disconnect(ctx) }()
	assert.Nil(t, pingOK(c))
	settle(rec, "_unknown", "app-0007")
	pre, ok := appStatus(rec, "_unknown")
	assert.True(t, ok)
	assert.GreaterOrEqual(t, pre.Requests, int64(3), "the handshake and the login steps are recorded before the identity is known")
	assert.EqualValues(t, 0, pre.Errors, "the steps of a successful login are not errors")

	// a failed login is one
	bad, err := scramClient(t, port, "app-0007", "nope", options.Client().SetServerSelectionTimeout(2*time.Second))
	if err == nil {
		_ = pingOK(bad)
		_ = bad.Disconnect(ctx)
	}
	settle(rec, "_unknown")
	after, _ := appStatus(rec, "_unknown")
	assert.Greater(t, after.Errors, int64(0))
}
