// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
	"go.uber.org/zap"
)

func txnDoc(command string) bson.D {
	return bson.D{{Key: command, Value: 1}, {Key: "lsid", Value: bson.D{{Key: "id", Value: primitive.Binary{Subtype: 4, Data: make([]byte, 16)}}}},
		{Key: "txnNumber", Value: int64(1)}, {Key: "autocommit", Value: false}, {Key: "$db", Value: "admin"}}
}

// replyDoc decodes the command document of a reply.
func replyDoc(t *testing.T, rep *Message) bson.M {
	t.Helper()
	op, err := Decode(rep.Wm)
	assert.Nil(t, err)
	var m bson.M
	assert.Nil(t, bson.Unmarshal(CommandDocument(op), &m))
	return m
}

func labelsOf(m bson.M) []string {
	var out []string
	if a, ok := m["errorLabels"].(bson.A); ok {
		for _, l := range a {
			out = append(out, l.(string))
		}
	}
	return out
}

func TestFailureReplyCodesAndLabels(t *testing.T) {
	insert := decodedRequest(t, bson.D{{Key: "insert", Value: "c"}, {Key: "$db", Value: "d"}})
	update := decodedRequest(t, bson.D{{Key: "update", Value: "c"}, {Key: "lsid", Value: bson.D{{Key: "id", Value: primitive.Binary{Subtype: 4, Data: make([]byte, 16)}}}},
		{Key: "txnNumber", Value: int64(1)}, {Key: "autocommit", Value: false}, {Key: "$db", Value: "d"}})
	commit := decodedRequest(t, txnDoc("commitTransaction"))
	cause := errors.New("dial tcp 10.1.2.3:27017: connection refused")

	for _, tc := range []struct {
		name   string
		op     Operation
		err    error
		code   int32
		cname  string
		labels []string
	}{
		{"writes disabled", insert, WritesDisabledFailure(), 13, "Unauthorized", nil},
		{"no cluster", insert, NoClusterFailure(), 1, "InternalError", nil},
		{"closed", insert, ClosedFailure(errors.New("connection closed")), 91, "ShutdownInProgress", []string{"RetryableWriteError"}},
		{"no server", insert, NoServerFailure(cause), 6, "HostUnreachable", []string{"RetryableWriteError"}},
		{"checkout", insert, CheckoutFailure(cause), 6, "HostUnreachable", []string{"RetryableWriteError"}},
		{"upstream", insert, UpstreamFailure(cause), 9001, "SocketException", []string{"RetryableWriteError"}},
		{"internal", insert, InternalFailure(cause, false), 1, "InternalError", nil},
		{"in a transaction", update, CheckoutFailure(cause), 6, "HostUnreachable", []string{"TransientTransactionError"}},
		{"commit that was sent", commit, UpstreamFailure(cause), 9001, "SocketException", []string{"UnknownTransactionCommitResult", "RetryableWriteError"}},
		{"commit that was not sent", commit, CheckoutFailure(cause), 6, "HostUnreachable", []string{"TransientTransactionError"}},
		{"wrapped", insert, fmt.Errorf("outer: %w", NoServerFailure(cause)), 6, "HostUnreachable", []string{"RetryableWriteError"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rep, f := FailureReply(tc.op, tc.err)
			if !assert.NotNil(t, rep) || !assert.NotNil(t, f) {
				return
			}
			d := replyDoc(t, rep)
			assert.EqualValues(t, 0.0, d["ok"])
			assert.EqualValues(t, tc.code, d["code"])
			assert.Equal(t, tc.cname, d["codeName"])
			assert.Equal(t, tc.labels, labelsOf(d))
			// the cause (host names, addresses) is for the log, not for the app
			assert.NotContains(t, d["errmsg"], "10.1.2.3")
			assert.NotContains(t, d["errmsg"], "connection refused")
			assert.Equal(t, tc.op.RequestID(), mustResponseTo(t, rep))
			assert.NotNil(t, mustDecode(t, rep).Error(), "a driver reads it as a command error")
		})
	}
}

func mustDecode(t *testing.T, m *Message) Operation {
	t.Helper()
	op, err := Decode(m.Wm)
	assert.Nil(t, err)
	return op
}

func mustResponseTo(t *testing.T, m *Message) int32 {
	t.Helper()
	_, _, responseTo, _, _, ok := wiremessage.ReadHeader(m.Wm)
	assert.True(t, ok)
	return responseTo
}

func TestCancellationIsTheProxyShuttingDown(t *testing.T) {
	// Close cancels the context of the requests in flight: whatever step noticed it, the answer is ShutdownInProgress
	for _, f := range []*Failure{
		NoServerFailure(context.Canceled), CheckoutFailure(fmt.Errorf("x: %w", context.Canceled)), UpstreamFailure(context.Canceled),
	} {
		assert.EqualValues(t, 91, f.Code)
		assert.True(t, f.Retry)
	}
	assert.True(t, UpstreamFailure(context.Canceled).Sent, "a request that was on a connection may have been executed")
}

func TestFailureReplyOnlyForFailures(t *testing.T) {
	insert := decodedRequest(t, bson.D{{Key: "insert", Value: "c"}, {Key: "$db", Value: "d"}})
	rep, f := FailureReply(insert, errors.New("something else"))
	assert.Nil(t, rep)
	assert.Nil(t, f)
	rep, f = FailureReply(insert, nil)
	assert.Nil(t, rep)
	assert.Nil(t, f)
}

func TestFailureHasNoReplyForARequestThatCannotBeAnswered(t *testing.T) {
	b := bsoncoreDoc(t, bson.D{{Key: "insert", Value: "c"}})
	noReply := &opMsg{reqID: 5, flags: wiremessage.MoreToCome, sections: []opMsgSection{&opMsgSectionSingle{msg: b}}}
	rep, f := FailureReply(noReply, WritesDisabledFailure())
	assert.Nil(t, rep, "an unacknowledged write has nowhere to carry an error: the connection is closed")
	assert.NotNil(t, f, "but the caller still learns what failed")
}

func TestFailureReplyToLegacyCommand(t *testing.T) {
	q := &opQuery{reqID: 9, fullCollectionName: "admin.$cmd", query: bsoncoreDoc(t, bson.D{{Key: "ping", Value: 1}})}
	rep, _ := FailureReply(q, NoServerFailure(errors.New("x")))
	if assert.NotNil(t, rep) {
		_, _, responseTo, opCode, _, _ := wiremessage.ReadHeader(rep.Wm)
		assert.Equal(t, wiremessage.OpReply, opCode)
		assert.EqualValues(t, 9, responseTo)
	}
}

// A Mongo whose servers cannot be reached answers with a failure and not with a bare error.
func TestRoundTripFailsWithAFailure(t *testing.T) {
	m := &Mongo{log: zap.NewNop()}
	req := NewOpMsg(bsoncoreDoc(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "d"}}), nil)
	req.Op = decodedRequest(t, bson.D{{Key: "find", Value: "c"}, {Key: "$db", Value: "d"}})
	_, err := m.RoundTrip(req, nil)
	var f *Failure
	assert.True(t, errors.As(err, &f))
	assert.EqualValues(t, 91, f.Code, "a Mongo that was closed")
}
