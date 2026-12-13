// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package auth

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

func TestStoreWithoutAFileTakesItsUsersFromReplace(t *testing.T) {
	s := NewStore()
	assert.Equal(t, 0, s.Len())
	assert.False(t, s.HasFile())
	assert.Nil(t, s.ReloadNow(), "nothing to read")
	s.Watch(make(chan struct{}), time.Hour, zap.NewNop()) // returns at once: there is no file

	a, err := NewEntry("pw-a", 0, []string{"db_a"})
	assert.Nil(t, err)
	b, err := NewEntry("pw-b", 0, nil)
	assert.Nil(t, err)
	assert.Nil(t, s.Replace(map[string]UserEntry{"app-a": a, "app-b": b}))
	assert.Equal(t, 2, s.Len())
	u, ok := s.Lookup("app-a")
	assert.True(t, ok)
	assert.True(t, u.Databases["db_a"])

	// one bad entry rejects all of the set; the users stay as they were
	err = s.Replace(map[string]UserEntry{"app-c": b, "app-bad": {Iterations: 1}})
	assert.Error(t, err)
	assert.Equal(t, 2, s.Len())
	_, ok = s.Lookup("app-c")
	assert.False(t, ok)

	// an app that is no longer in the set cannot log in
	assert.Nil(t, s.Replace(map[string]UserEntry{"app-b": b}))
	_, ok = s.Lookup("app-a")
	assert.False(t, ok)
}
