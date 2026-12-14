// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReadSourceFile(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "d.json")
	assert.Nil(t, os.WriteFile(p, []byte(`{"Clusters":{}}`), 0o600))
	for _, src := range []string{p, "file://" + p} {
		b, err := readSource(context.Background(), src)
		assert.Nil(t, err, src)
		assert.Equal(t, `{"Clusters":{}}`, string(b), src)
	}
	_, err := readSource(context.Background(), filepath.Join(dir, "missing.json"))
	assert.NotNil(t, err)
	_, err = readSource(context.Background(), "")
	assert.NotNil(t, err)
}

func TestReadSourceHTTP(t *testing.T) {
	big := strings.Repeat("x", maxSourceBytes+10)
	var gotUser, gotPass string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUser, gotPass, _ = r.BasicAuth()
		switch r.URL.Path {
		case "/ok":
			_, _ = w.Write([]byte(`{"Clusters":{}}`))
		case "/big":
			_, _ = w.Write([]byte(big))
		case "/redirect":
			http.Redirect(w, r, "/ok", http.StatusFound)
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	b, err := readSource(context.Background(), srv.URL+"/ok")
	assert.Nil(t, err)
	assert.Equal(t, `{"Clusters":{}}`, string(b))
	b, err = readSource(context.Background(), srv.URL+"/redirect")
	assert.Nil(t, err)
	assert.Equal(t, `{"Clusters":{}}`, string(b))

	_, err = readSource(context.Background(), srv.URL+"/missing")
	if assert.NotNil(t, err) {
		assert.Contains(t, err.Error(), "404")
	}
	_, err = readSource(context.Background(), srv.URL+"/big")
	if assert.NotNil(t, err) {
		assert.Contains(t, err.Error(), "larger than")
	}
	_, err = readSource(context.Background(), srv.URL+"/loop")
	assert.NotNil(t, err)

	// basic authentication from the URL is sent, and the password is not in the error
	withAuth := strings.Replace(srv.URL, "http://", "http://dyn:s3cret@", 1)
	_, err = readSource(context.Background(), withAuth+"/ok")
	assert.Nil(t, err)
	assert.Equal(t, "dyn", gotUser)
	assert.Equal(t, "s3cret", gotPass)
	_, err = readSource(context.Background(), withAuth+"/missing")
	if assert.NotNil(t, err) {
		assert.NotContains(t, err.Error(), "s3cret")
	}
}

func TestReadSourceRefusesTheOtherProtocols(t *testing.T) {
	for _, src := range []string{"s3::https://s3.amazonaws.com/b/k.json", "s3://bucket/key.json", "gcs::https://x/y", "git::https://github.com/a/b.git//f.json",
		"ftp://host/f.json", "hg::https://x/y", "https+insecure://x"} {
		_, err := readSource(context.Background(), src)
		if assert.NotNil(t, err, src) {
			assert.Contains(t, err.Error(), "unsupported dynamic source", src)
		}
	}
	// the password of a refused URL is not echoed either
	_, err := readSource(context.Background(), "ftp://u:hunter2@host/f.json")
	if assert.NotNil(t, err) {
		assert.NotContains(t, err.Error(), "hunter2")
	}
}
