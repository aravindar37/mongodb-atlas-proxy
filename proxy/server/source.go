// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// maxSourceBytes is the largest dynamic configuration that is read. A configuration with thousands of apps is a few
// hundred kilobytes; anything near this size is a mistake (or a hostile server), not a configuration.
const maxSourceBytes = 8 << 20

// sourceTimeout bounds one read of an HTTP(S) source.
const sourceTimeout = 15 * time.Second

// readSource reads the dynamic configuration from a file (a path, or file://path) or from an http:// or https:// URL.
// Nothing else is accepted. Earlier versions used go-getter, which also fetched from S3, GCS, git and Mercurial, followed
// archives and had several published vulnerabilities (file reads, symlink and decompression problems); the proxy needs
// none of that. A URL with a user name and password keeps them (basic authentication); the body is capped at 8 MiB.
func readSource(ctx context.Context, src string) ([]byte, error) {
	if src == "" {
		return nil, fmt.Errorf("no source")
	}
	if i := strings.Index(src, "://"); i > 0 || strings.Contains(src, "::") {
		u, err := url.Parse(src)
		if err != nil || strings.Contains(src, "::") {
			return nil, fmt.Errorf("unsupported dynamic source %q: use a file path, file://, http:// or https://", redact(src))
		}
		switch strings.ToLower(u.Scheme) {
		case "http", "https":
			return readHTTP(ctx, u)
		case "file":
			return readFile(u.Path)
		default:
			return nil, fmt.Errorf("unsupported dynamic source %q: use a file path, file://, http:// or https://", redact(src))
		}
	}
	return readFile(src)
}

func readFile(path string) ([]byte, error) {
	f, err := os.Open(path) // #nosec G304 -- the operator names the configuration file on the command line
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return readLimited(f)
}

func readHTTP(ctx context.Context, u *url.URL) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, sourceTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := (&http.Client{CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return fmt.Errorf("stopped after 5 redirects")
		}
		return nil
	}}).Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s: %v", redact(u.String()), redactErr(err, u))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: HTTP %s", redact(u.String()), resp.Status)
	}
	return readLimited(resp.Body)
}

func readLimited(r io.Reader) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, maxSourceBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxSourceBytes {
		return nil, fmt.Errorf("the dynamic configuration is larger than %d bytes", maxSourceBytes)
	}
	return b, nil
}

// redact removes a password from a URL before it is logged.
func redact(s string) string {
	if u, err := url.Parse(s); err == nil && u.User != nil {
		return u.Redacted()
	}
	return s
}

func redactErr(err error, u *url.URL) string {
	msg := err.Error()
	if u.User != nil {
		if p, ok := u.User.Password(); ok && p != "" {
			msg = strings.ReplaceAll(msg, p, "xxxxx")
		}
	}
	return msg
}
