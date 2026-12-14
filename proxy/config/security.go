// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package config

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/server"
)

// securityFlags are the listener hardening and authentication settings from the command line.
type securityFlags struct {
	maxMessage     int
	maxConns       int
	maxConnsPerIP  int
	messageTimeout time.Duration
	idleTimeout    time.Duration
	writeTimeout   time.Duration
	allowCIDR      string

	tlsCert, tlsKey, tlsClientCA string
	usersFile                    string
	usersFromMetadata            bool
	mtls                         bool
	enforceDB                    bool
	authFailDelay                time.Duration
}

func (f *securityFlags) register() {
	d := server.DefaultLimits()
	flag.IntVar(&f.maxMessage, "max-message-bytes", d.MaxMessageBytes, "Largest wire message a client may send (MongoDB's own limit is 48000000)")
	flag.IntVar(&f.maxConns, "max-connections", d.MaxConnections, "Open client connections allowed per listener (0: no limit)")
	flag.IntVar(&f.maxConnsPerIP, "max-connections-per-ip", 0, "Open client connections allowed per source address and listener (0: no limit)")
	flag.DurationVar(&f.messageTimeout, "message-timeout", d.MessageTimeout, "Time a client has to send the rest of a message once it started (0: no limit)")
	flag.DurationVar(&f.idleTimeout, "idle-timeout", 0, "Close a client connection that sends nothing for this long (0: never; pooled app connections idle for long)")
	flag.DurationVar(&f.writeTimeout, "write-timeout", d.WriteTimeout, "Time allowed to write one reply to a client (0: no limit)")
	flag.StringVar(&f.allowCIDR, "allow-cidr", "", "Comma separated source addresses or CIDR ranges that may connect (empty: any); not applied to unix sockets")
	flag.StringVar(&f.tlsCert, "tls-cert", "", "PEM certificate chain: makes the listeners speak TLS (with -tls-key)")
	flag.StringVar(&f.tlsKey, "tls-key", "", "PEM private key of -tls-cert")
	flag.StringVar(&f.tlsClientCA, "tls-client-ca", "", "PEM file of the CA that signs client certificates: clients must present one")
	flag.StringVar(&f.usersFile, "auth-users", "", "Users file: clients must log in with SCRAM-SHA-256 as an app (see the hash-password command)")
	flag.BoolVar(&f.usersFromMetadata, "auth-metadata-users", false, "Clients must log in with SCRAM-SHA-256 as an app; the users come from the metadata store (-metadata-uri) instead of a users file")
	flag.BoolVar(&f.mtls, "auth-mtls", false, "Identify an app by the common name of its client certificate (needs -tls-client-ca)")
	flag.BoolVar(&f.enforceDB, "enforce-db", false, "Let an authenticated app use only its own databases (-app-db-pattern, or the user's databases)")
	flag.DurationVar(&f.authFailDelay, "auth-fail-delay", server.DefaultAuthFailDelay, "Delay before the reply to a failed login")
}

// build turns the flags into the proxy's security settings. It returns nil when nothing was asked for beyond the default
// limits, so that a proxy started as before keeps its behaviour (apart from the default limits).
func (f *securityFlags) build(dbPattern *regexp.Regexp, dbTemplate string) (*server.Security, error) {
	sec := &server.Security{
		Limits: server.Limits{
			MaxMessageBytes: f.maxMessage, MaxConnections: f.maxConns, MaxConnectionsPerIP: f.maxConnsPerIP,
			MessageTimeout: f.messageTimeout, IdleTimeout: f.idleTimeout, WriteTimeout: f.writeTimeout,
		},
		MTLSIdentity:    f.mtls,
		EnforceDB:       f.enforceDB,
		Policy:          &auth.Policy{DBPattern: dbPattern, DBTemplate: dbTemplate},
		AuthFailDelay:   f.authFailDelay,
		MaxAuthFailures: server.DefaultMaxAuthFailures,
	}
	if f.maxMessage < 0 || f.maxConns < 0 || f.maxConnsPerIP < 0 {
		return nil, errors.New("limits cannot be negative")
	}
	nets, err := parseCIDRs(f.allowCIDR)
	if err != nil {
		return nil, err
	}
	sec.Limits.AllowedNets = nets

	if (f.tlsCert == "") != (f.tlsKey == "") {
		return nil, errors.New("-tls-cert and -tls-key go together")
	}
	if f.tlsClientCA != "" && f.tlsCert == "" {
		return nil, errors.New("-tls-client-ca needs -tls-cert and -tls-key")
	}
	if f.tlsCert != "" {
		cert, err := tls.LoadX509KeyPair(f.tlsCert, f.tlsKey)
		if err != nil {
			return nil, fmt.Errorf("tls certificate: %w", err)
		}
		sec.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		if f.tlsClientCA != "" {
			pem, err := os.ReadFile(f.tlsClientCA) // #nosec G304 -- operator-supplied path
			if err != nil {
				return nil, fmt.Errorf("tls client ca: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, errors.New("tls client ca: no certificate found in the file")
			}
			sec.TLS.ClientCAs = pool
			sec.TLS.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}
	if f.usersFile != "" && f.usersFromMetadata {
		return nil, errors.New("-auth-users and -auth-metadata-users are alternatives: the users come from a file or from the metadata store")
	}
	if f.usersFile != "" {
		if sec.Users, err = auth.LoadStore(f.usersFile); err != nil {
			return nil, fmt.Errorf("users file: %w", err)
		}
	}
	if f.usersFromMetadata {
		sec.Users = auth.NewStore() // empty until the metadata store has been read, which happens before any listener starts
	}
	if err := sec.Validate(); err != nil {
		return nil, err
	}
	return sec, nil
}

func parseCIDRs(list string) ([]*net.IPNet, error) {
	var out []*net.IPNet
	for _, item := range strings.Split(list, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if !strings.Contains(item, "/") {
			if ip := net.ParseIP(item); ip != nil && ip.To4() != nil {
				item += "/32"
			} else {
				item += "/128"
			}
		}
		_, n, err := net.ParseCIDR(item)
		if err != nil {
			return nil, fmt.Errorf("-allow-cidr: %w", err)
		}
		out = append(out, n)
	}
	return out, nil
}

// RunHashPassword is the "hash-password" command: it reads a password from standard input (never from the command line)
// and prints the users-file entry for an app, or adds it to a users file. It returns the process exit code.
func RunHashPassword(args []string, in io.Reader, out, errOut io.Writer) int {
	say := func(w io.Writer, format string, a ...any) { _, _ = fmt.Fprintf(w, format+"\n", a...) } // a failed write to the terminal is not actionable
	fs := flag.NewFlagSet("hash-password", flag.ContinueOnError)
	fs.SetOutput(errOut)
	user := fs.String("user", "", "app name, for example app-0007 (required)")
	dbs := fs.String("databases", "", "comma separated databases the app may use, in addition to -app-db-pattern")
	iters := fs.Int("iterations", auth.DefaultIterations, "SCRAM iteration count")
	file := fs.String("file", "", "users file to add the app to (created with mode 0600); default: print the entry")
	fs.Usage = func() {
		_, _ = io.WriteString(errOut, "Usage: read -rs PASSWORD; printf '%s' \"$PASSWORD\" | mongodb-atlas-proxy hash-password -user app-0007 [-databases a,b] [-file users.json]\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *user == "" {
		fs.Usage()
		return 2
	}
	line, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && err != io.EOF {
		say(errOut, "reading the password: %v", err)
		return 1
	}
	password := strings.TrimRight(line, "\r\n")
	var databases []string
	for _, d := range strings.Split(*dbs, ",") {
		if d = strings.TrimSpace(d); d != "" {
			databases = append(databases, d)
		}
	}
	entry, err := auth.NewEntry(password, *iters, databases)
	if err != nil {
		say(errOut, "error: %v", err)
		return 1
	}
	f := auth.File{Users: map[string]auth.UserEntry{}}
	if *file != "" {
		if b, err := os.ReadFile(*file); err == nil { // #nosec G304 -- operator-supplied path
			if err := json.Unmarshal(b, &f); err != nil {
				say(errOut, "error: %s is not a users file: %v", *file, err)
				return 1
			}
			if f.Users == nil {
				f.Users = map[string]auth.UserEntry{}
			}
		} else if !os.IsNotExist(err) {
			say(errOut, "error: %v", err)
			return 1
		}
	}
	f.Users[*user] = entry
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		say(errOut, "error: %v", err)
		return 1
	}
	if *file == "" {
		single, _ := json.MarshalIndent(auth.File{Users: map[string]auth.UserEntry{*user: entry}}, "", "  ")
		say(out, "%s", single)
		return 0
	}
	// write next to the file and rename, so a reader of the users file never sees half of it
	tmp, err := os.CreateTemp(filepath.Dir(*file), ".users-*")
	if err != nil {
		say(errOut, "error: %v", err)
		return 1
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if err := tmp.Chmod(0o600); err != nil {
		say(errOut, "error: %v", err)
		return 1
	}
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		say(errOut, "error: %v", err)
		return 1
	}
	if err := tmp.Close(); err != nil {
		say(errOut, "error: %v", err)
		return 1
	}
	if err := os.Rename(tmp.Name(), *file); err != nil {
		say(errOut, "error: %v", err)
		return 1
	}
	say(out, "%s saved in %s", *user, *file)
	return 0
}
