// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package auth

import (
	"github.com/xdg-go/scram"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
)

// Mechanism is the only SASL mechanism the proxy accepts.
const Mechanism = "SCRAM-SHA-256"

// Error is a failure that is sent to the client as a MongoDB error reply.
type Error struct {
	Code     int32
	CodeName string
	Msg      string
}

func (e *Error) Error() string { return e.CodeName + ": " + e.Msg }

var (
	// ErrAuthFailed is the only answer to a failed login: it does not say whether the user exists.
	ErrAuthFailed = &Error{Code: 18, CodeName: "AuthenticationFailed", Msg: "Authentication failed."}
	errBadMech    = &Error{Code: 334, CodeName: "MechanismUnavailable", Msg: "Unsupported authentication mechanism"}
	errBadCommand = &Error{Code: 9, CodeName: "FailedToParse", Msg: "Malformed authentication command"}
	errBadConv    = &Error{Code: 17, CodeName: "ProtocolError", Msg: "No SASL session state found"}
)

type stage int

const (
	stageNone        stage = iota
	stageClientFinal       // server-first sent, waiting for the client's proof
	stageEmpty             // server-final sent without done, waiting for the empty message of the exchange
)

// Session is the SASL state of one client connection.
type Session struct {
	store *Store
	srv   *scram.Server
	conv  *scram.ServerConversation
	id    int32
	next  int32
	skip  bool // the client asked to skip the last, empty exchange
	stage stage
	user  *User
}

// NewSession starts the authentication state of a connection.
func NewSession(store *Store) (*Session, error) {
	srv, err := scram.SHA256.NewServer(func(name string) (scram.StoredCredentials, error) { return store.credentials(name), nil })
	if err != nil {
		return nil, err
	}
	return &Session{store: store, srv: srv}, nil
}

// User is the user the connection authenticated as, once Handle has reported done.
func (s *Session) User() *User { return s.user }

// Handle processes one saslStart or saslContinue command document. It returns the reply document and whether the client
// is now authenticated. Every failure is returned as an *Error whose text is safe to show to the client.
func (s *Session) Handle(cmd bsoncore.Document, command string) (reply bsoncore.Document, authenticated bool, err *Error) {
	switch command {
	case "saslStart":
		return s.start(cmd)
	case "saslContinue":
		return s.cont(cmd)
	}
	return nil, false, errBadCommand
}

func payloadOf(cmd bsoncore.Document) ([]byte, bool) {
	v := cmd.Lookup("payload")
	if _, b, ok := v.BinaryOK(); ok {
		return b, true
	}
	if str, ok := v.StringValueOK(); ok {
		return []byte(str), true
	}
	return nil, false
}

func (s *Session) start(cmd bsoncore.Document) (bsoncore.Document, bool, *Error) {
	s.reset()
	if mech, _ := cmd.Lookup("mechanism").StringValueOK(); mech != Mechanism {
		return nil, false, errBadMech
	}
	payload, ok := payloadOf(cmd)
	if !ok {
		return nil, false, errBadCommand
	}
	if skip, ok := cmd.Lookup("options", "skipEmptyExchange").BooleanOK(); ok {
		s.skip = skip
	}
	s.conv = s.srv.NewConversation()
	first, err := s.conv.Step(string(payload))
	if err != nil {
		s.reset()
		return nil, false, ErrAuthFailed
	}
	s.next++
	s.id = s.next
	s.stage = stageClientFinal
	return s.reply(false, []byte(first)), false, nil
}

func (s *Session) cont(cmd bsoncore.Document) (bsoncore.Document, bool, *Error) {
	id, ok := cmd.Lookup("conversationId").AsInt32OK()
	if s.stage == stageNone || !ok || id != s.id {
		return nil, false, errBadConv
	}
	payload, ok := payloadOf(cmd)
	if !ok {
		s.reset()
		return nil, false, errBadCommand
	}
	switch s.stage {
	case stageClientFinal:
		final, err := s.conv.Step(string(payload))
		if err != nil || !s.conv.Valid() {
			s.reset()
			return nil, false, ErrAuthFailed
		}
		u, ok := s.store.Lookup(s.conv.Username())
		if !ok { // cannot happen with valid proof, since stand-in credentials never verify; kept as a guard
			s.reset()
			return nil, false, ErrAuthFailed
		}
		s.user = u
		if s.skip {
			s.stage = stageNone
			return s.reply(true, []byte(final)), true, nil
		}
		s.stage = stageEmpty
		return s.reply(false, []byte(final)), false, nil
	case stageEmpty:
		if len(payload) != 0 {
			s.reset()
			return nil, false, errBadCommand
		}
		s.stage = stageNone
		return s.reply(true, nil), true, nil
	}
	return nil, false, errBadConv
}

func (s *Session) reset() {
	s.conv, s.stage, s.skip = nil, stageNone, false
	s.user = nil
}

func (s *Session) reply(done bool, payload []byte) bsoncore.Document {
	if payload == nil {
		payload = []byte{}
	}
	b, err := bson.Marshal(bson.D{
		{Key: "conversationId", Value: s.id},
		{Key: "done", Value: done},
		{Key: "payload", Value: primitive.Binary{Subtype: 0, Data: payload}},
		{Key: "ok", Value: 1.0},
	})
	if err != nil {
		return nil
	}
	return b
}
