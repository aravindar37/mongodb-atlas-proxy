// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package config

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/server"
)

func TestParseCIDRs(t *testing.T) {
	nets, err := parseCIDRs("10.0.0.1, 10.1.0.0/16 ,::1,")
	assert.Nil(t, err)
	assert.Len(t, nets, 3)
	assert.True(t, nets[0].Contains([]byte{10, 0, 0, 1}))
	assert.Equal(t, "10.0.0.1/32", nets[0].String(), "a single address is a /32")
	assert.Equal(t, "::1/128", nets[2].String())
	none, err := parseCIDRs("")
	assert.Nil(t, err)
	assert.Len(t, none, 0)
	_, err = parseCIDRs("10.0.0.0/33")
	assert.NotNil(t, err)
	_, err = parseCIDRs("not-an-address")
	assert.NotNil(t, err)
}

func TestHashPasswordCommand(t *testing.T) {
	var out, errOut bytes.Buffer
	code := RunHashPassword([]string{"-user", "app-0001", "-databases", "a, b", "-iterations", "4096"}, strings.NewReader("s3cret-pw\n"), &out, &errOut)
	assert.Equal(t, 0, code, errOut.String())
	assert.NotContains(t, out.String(), "s3cret-pw", "the password is never printed")
	var f auth.File
	assert.Nil(t, json.Unmarshal(out.Bytes(), &f))
	e, ok := f.Users["app-0001"]
	assert.True(t, ok)
	assert.Equal(t, 4096, e.Iterations)
	assert.Equal(t, []string{"a", "b"}, e.Databases)

	// adding to a file: created with mode 0600, a second user is added, the first one stays, and the file loads
	path := filepath.Join(t.TempDir(), "users.json")
	for _, u := range []string{"app-0001", "app-0002"} {
		out.Reset()
		errOut.Reset()
		code = RunHashPassword([]string{"-user", u, "-file", path, "-iterations", "4096"}, strings.NewReader("pw-"+u), &out, &errOut)
		assert.Equal(t, 0, code, errOut.String())
	}
	fi, err := os.Stat(path)
	assert.Nil(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
	store, err := auth.LoadStore(path)
	assert.Nil(t, err)
	assert.Equal(t, 2, store.Len())
	_, ok = store.Lookup("app-0002")
	assert.True(t, ok)
	// the same user again replaces the entry (a password change)
	before, _ := os.ReadFile(path)
	code = RunHashPassword([]string{"-user", "app-0001", "-file", path, "-iterations", "4096"}, strings.NewReader("a-new-password"), &out, &errOut)
	assert.Equal(t, 0, code)
	after, _ := os.ReadFile(path)
	assert.NotEqual(t, string(before), string(after))
	store, _ = auth.LoadStore(path)
	assert.Equal(t, 2, store.Len())

	// mistakes
	assert.Equal(t, 2, RunHashPassword([]string{}, strings.NewReader("pw"), &out, &errOut), "-user is required")
	assert.Equal(t, 1, RunHashPassword([]string{"-user", "x"}, strings.NewReader(""), &out, &errOut), "an empty password")
	assert.Equal(t, 1, RunHashPassword([]string{"-user", "x", "-iterations", "10"}, strings.NewReader("pw"), &out, &errOut), "too few iterations")
	bad := filepath.Join(t.TempDir(), "bad.json")
	assert.Nil(t, os.WriteFile(bad, []byte("{nope"), 0o600))
	assert.Equal(t, 1, RunHashPassword([]string{"-user", "x", "-file", bad}, strings.NewReader("pw"), &out, &errOut), "a file that is not a users file is left alone")
	b, _ := os.ReadFile(bad)
	assert.Equal(t, "{nope", string(b))
}

func writePEMs(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	assert.Nil(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "proxy"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	assert.Nil(t, err)
	kb, err := x509.MarshalECPrivateKey(key)
	assert.Nil(t, err)
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	assert.Nil(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	assert.Nil(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600))
	return
}

func defaults() securityFlags {
	d := server.DefaultLimits()
	return securityFlags{maxMessage: d.MaxMessageBytes, maxConns: d.MaxConnections, messageTimeout: d.MessageTimeout, writeTimeout: d.WriteTimeout, authFailDelay: server.DefaultAuthFailDelay}
}

func TestSecurityFlagsBuild(t *testing.T) {
	// nothing asked for: default limits, no authentication
	sec, err := (&securityFlags{}).build(nil, "")
	assert.Nil(t, err)
	assert.Nil(t, sec.Users)
	assert.Nil(t, sec.TLS)

	f := defaults()
	f.allowCIDR = "10.0.0.0/8"
	sec, err = f.build(nil, "")
	assert.Nil(t, err)
	assert.Len(t, sec.Limits.AllowedNets, 1)
	assert.Equal(t, server.DefaultMaxMessageBytes, sec.Limits.MaxMessageBytes)

	cert, key := writePEMs(t)
	f = defaults()
	f.tlsCert, f.tlsKey = cert, key
	sec, err = f.build(nil, "")
	assert.Nil(t, err)
	if assert.NotNil(t, sec.TLS) {
		assert.Equal(t, uint16(tls.VersionTLS12), sec.TLS.MinVersion)
		assert.Equal(t, tls.NoClientCert, sec.TLS.ClientAuth)
	}
	f.tlsClientCA = cert // a self-signed certificate is its own CA
	f.mtls = true
	sec, err = f.build(nil, "")
	assert.Nil(t, err)
	assert.Equal(t, tls.RequireAndVerifyClientCert, sec.TLS.ClientAuth)
	assert.True(t, sec.MTLSIdentity)

	for name, mod := range map[string]func(*securityFlags){
		"cert without key":       func(f *securityFlags) { f.tlsCert, f.tlsKey = cert, "" },
		"client CA without cert": func(f *securityFlags) { f.tlsClientCA = cert },
		"unreadable key":         func(f *securityFlags) { f.tlsCert, f.tlsKey = cert, cert },
		"client CA that is empty": func(f *securityFlags) {
			f.tlsCert, f.tlsKey, f.tlsClientCA = cert, key, filepath.Join(t.TempDir(), "none.pem")
		},
		"enforce without auth":   func(f *securityFlags) { f.enforceDB = true },
		"mtls without client CA": func(f *securityFlags) { f.tlsCert, f.tlsKey, f.mtls = cert, key, true },
		"missing users file":     func(f *securityFlags) { f.usersFile = filepath.Join(t.TempDir(), "none.json") },
		"negative limit":         func(f *securityFlags) { f.maxConns = -1 },
		"bad cidr":               func(f *securityFlags) { f.allowCIDR = "300.1.1.1" },
	} {
		f := defaults()
		mod(&f)
		_, err := f.build(nil, "")
		assert.NotNil(t, err, name)
	}

	// a users file turns on the login requirement
	path := filepath.Join(t.TempDir(), "u.json")
	assert.Equal(t, 0, RunHashPassword([]string{"-user", "app-1", "-file", path, "-iterations", "4096"}, strings.NewReader("pw"), &bytes.Buffer{}, &bytes.Buffer{}))
	f = defaults()
	f.usersFile, f.enforceDB = path, true
	sec, err = f.build(nil, "")
	assert.Nil(t, err)
	if assert.NotNil(t, sec.Users) {
		assert.Equal(t, 1, sec.Users.Len())
	}
	assert.True(t, sec.EnforceDB)
}
