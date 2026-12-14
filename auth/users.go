// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

// Package auth authenticates the proxy's clients with SCRAM-SHA-256 and decides which databases an authenticated
// application may use. Passwords are never stored: the users file holds the salted keys that SCRAM needs.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/xdg-go/scram"
	"go.uber.org/zap"
)

const (
	// DefaultIterations is the iteration count MongoDB uses for SCRAM-SHA-256.
	DefaultIterations = 15000
	// MinIterations is the lowest count MongoDB itself accepts for SCRAM-SHA-256.
	MinIterations = 4096
)

// UserEntry is one user in the users file. An app uses its name (for example app-0007) as the user name.
type UserEntry struct {
	Iterations int      `json:"iterations"`
	Salt       string   `json:"salt"`      // base64
	StoredKey  string   `json:"storedKey"` // base64
	ServerKey  string   `json:"serverKey"` // base64
	Databases  []string `json:"databases,omitempty"`
}

// File is the layout of the users file.
type File struct {
	Users map[string]UserEntry `json:"users"`
}

// User is a loaded user.
type User struct {
	Name      string
	Cred      scram.StoredCredentials
	Databases map[string]bool
}

// NewEntry derives the users-file entry for a password: a random salt and the SCRAM-SHA-256 stored and server keys. The
// password itself is not kept.
func NewEntry(password string, iterations int, databases []string) (UserEntry, error) {
	if iterations == 0 {
		iterations = DefaultIterations
	}
	if iterations < MinIterations {
		return UserEntry{}, fmt.Errorf("iterations must be at least %d", MinIterations)
	}
	if password == "" {
		return UserEntry{}, errors.New("empty password")
	}
	salt := make([]byte, 24)
	if _, err := rand.Read(salt); err != nil {
		return UserEntry{}, err
	}
	client, err := scram.SHA256.NewClient("x", password, "")
	if err != nil {
		return UserEntry{}, err
	}
	cred := client.GetStoredCredentials(scram.KeyFactors{Salt: string(salt), Iters: iterations})
	return UserEntry{
		Iterations: iterations,
		Salt:       base64.StdEncoding.EncodeToString(salt),
		StoredKey:  base64.StdEncoding.EncodeToString(cred.StoredKey),
		ServerKey:  base64.StdEncoding.EncodeToString(cred.ServerKey),
		Databases:  databases,
	}, nil
}

func (e UserEntry) user(name string) (*User, error) {
	if e.Iterations < MinIterations {
		return nil, fmt.Errorf("user %q: iterations %d is below %d", name, e.Iterations, MinIterations)
	}
	salt, err := base64.StdEncoding.DecodeString(e.Salt)
	if err != nil || len(salt) == 0 {
		return nil, fmt.Errorf("user %q: bad salt", name)
	}
	stored, err := base64.StdEncoding.DecodeString(e.StoredKey)
	if err != nil || len(stored) != sha256.Size {
		return nil, fmt.Errorf("user %q: bad storedKey", name)
	}
	server, err := base64.StdEncoding.DecodeString(e.ServerKey)
	if err != nil || len(server) != sha256.Size {
		return nil, fmt.Errorf("user %q: bad serverKey", name)
	}
	u := &User{Name: name, Databases: map[string]bool{}}
	u.Cred = scram.StoredCredentials{KeyFactors: scram.KeyFactors{Salt: string(salt), Iters: e.Iterations}, StoredKey: stored, ServerKey: server}
	for _, d := range e.Databases {
		u.Databases[d] = true
	}
	return u, nil
}

// Store holds the users of a users file and re-reads the file when it changes, so apps can be added without a restart.
type Store struct {
	path string

	mu     sync.RWMutex
	users  map[string]*User
	mtime  time.Time
	secret []byte // for the stand-in credentials of unknown users
}

// NewStore returns a store without a file, empty until Replace gives it users: for users that come from the metadata
// store. Nobody can log in before that.
func NewStore() *Store {
	s := &Store{secret: make([]byte, 32), users: map[string]*User{}}
	if _, err := rand.Read(s.secret); err != nil {
		panic(err) // the system's random source failed: nothing safe can be done
	}
	return s
}

// Replace swaps all users for the entries, after checking every one of them: one bad entry rejects the whole set and the
// users stay as they were.
func (s *Store) Replace(entries map[string]UserEntry) error {
	users := make(map[string]*User, len(entries))
	for name, e := range entries {
		u, err := e.user(name)
		if err != nil {
			return err
		}
		users[name] = u
	}
	s.mu.Lock()
	s.users = users
	s.mu.Unlock()
	return nil
}

// HasFile reports whether the users come from a file (as opposed to Replace).
func (s *Store) HasFile() bool { return s.path != "" }

// ReloadNow reads the users file again at once, whether or not its modification time changed. It does nothing for a
// store that has no file.
func (s *Store) ReloadNow() error {
	if s.path == "" {
		return nil
	}
	return s.reload()
}

// LoadStore reads the users file. It fails if the file cannot be read or any entry is invalid.
func LoadStore(path string) (*Store, error) {
	s := &Store{path: path, secret: make([]byte, 32)}
	if _, err := rand.Read(s.secret); err != nil {
		return nil, err
	}
	if err := s.reload(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) reload() error {
	fi, err := os.Stat(s.path)
	if err != nil {
		return err
	}
	b, err := os.ReadFile(s.path) // #nosec G304 -- the path is an operator-supplied flag
	if err != nil {
		return err
	}
	var f File
	if err := json.Unmarshal(b, &f); err != nil {
		return fmt.Errorf("users file %s: %w", s.path, err)
	}
	users := make(map[string]*User, len(f.Users))
	for name, e := range f.Users {
		u, err := e.user(name)
		if err != nil {
			return fmt.Errorf("users file %s: %w", s.path, err)
		}
		users[name] = u
	}
	s.mu.Lock()
	s.users, s.mtime = users, fi.ModTime()
	s.mu.Unlock()
	return nil
}

// Watch checks the file every interval and reloads it when its modification time changed. A file that no longer parses is
// reported and the previous users stay in force. It returns when stop is closed.
func (s *Store) Watch(stop <-chan struct{}, interval time.Duration, log *zap.Logger) {
	if s.path == "" {
		return // no file: the users are set with Replace
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			fi, err := os.Stat(s.path)
			if err != nil {
				log.Error("Users file", zap.Error(err))
				continue
			}
			s.mu.RLock()
			same := fi.ModTime().Equal(s.mtime)
			s.mu.RUnlock()
			if same {
				continue
			}
			if err := s.reload(); err != nil {
				log.Error("Users file not reloaded, keeping the previous users", zap.Error(err))
				continue
			}
			log.Info("Users file reloaded", zap.Int("users", s.Len()))
		}
	}
}

// Len is the number of users.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.users)
}

// Lookup returns a user by name.
func (s *Store) Lookup(name string) (*User, bool) {
	s.mu.RLock()
	u, ok := s.users[name]
	s.mu.RUnlock()
	return u, ok
}

// credentials returns the stored credentials for the SCRAM exchange. For a name that is not a user it returns stand-in
// credentials derived from a per-process secret, so that an unknown user and a wrong password look the same to the client.
func (s *Store) credentials(name string) scram.StoredCredentials {
	if u, ok := s.Lookup(name); ok {
		return u.Cred
	}
	d := sha256.Sum256(append(append([]byte{}, s.secret...), name...))
	salt := d[:16]
	return scram.StoredCredentials{KeyFactors: scram.KeyFactors{Salt: string(salt), Iters: DefaultIterations}, StoredKey: d[:], ServerKey: d[:]}
}
