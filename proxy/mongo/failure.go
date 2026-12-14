// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package mongo

import (
	"context"
	"errors"
)

// A Failure is a failure of the proxy itself, as opposed to an error that the cluster answered: writes switched off for
// an address, no connection to a cluster for it, a proxy that is shutting down, no server to send the request to, no
// connection to check out, or a connection to the cluster that broke. The proxy answers it with an error reply, in the
// form of the request, and leaves the connection of the app open; before, it closed the connection, which a driver sees
// as a network error: it clears its pool, marks the proxy unknown and fails every request on that connection.
// Only broken framing (a message that cannot be decoded, a length outside the limits) still closes the connection.
//
// The codes are those a MongoDB server or mongos sends in the same situation, because apps do not know codes of ours:
//
//	writes disabled      13    Unauthorized         what a read-only user gets; drivers do not retry it
//	no cluster for the   1     InternalError        a configuration error; not retried
//	  address
//	shutting down        91    ShutdownInProgress   retryable once by a driver (the request never reached the cluster)
//	no server            6     HostUnreachable      retryable once
//	no connection        6     HostUnreachable      retryable once
//	waited too long for  50    MaxTimeMSExpired     not retried: the pool is saturated, a retry only queues again
//	  a connection
//	broken connection    9001  SocketException      retryable once (for writes, a retry is safe with retryWrites)
//	anything else        1     InternalError        not retried
//
// The messages are fixed and generic (the cause goes to the log): an app must not learn host names of the cluster.
// The labels follow the code: a failure that can be retried carries RetryableWriteError, or TransientTransactionError
// inside a transaction (UnknownTransactionCommitResult when a commit may have reached the cluster). No failure carries
// SystemOverloadedError, which is reserved for throttling (see the throttle package for why no RetryableError).
type Failure struct {
	Code     int32
	CodeName string
	Message  string // sent to the app: generic
	Cause    error  // for the log; never sent
	Retry    bool   // a driver may retry the request
	Sent     bool   // the request may have reached the cluster
	Local    bool   // the proxy answered at once, without a connection to the cluster
}

func (f *Failure) Error() string {
	if f.Cause != nil {
		return f.Message + ": " + f.Cause.Error()
	}
	return f.Message
}

func (f *Failure) Unwrap() error { return f.Cause }

// Labels sent with a failure.
const (
	LabelRetryableWrite           = "RetryableWriteError"
	LabelTransientTransaction     = "TransientTransactionError"
	LabelUnknownTransactionCommit = "UnknownTransactionCommitResult"
)

// WritesDisabledFailure is the answer to a write for an address whose writes are switched off in the dynamic file.
func WritesDisabledFailure() *Failure {
	return &Failure{Code: 13, CodeName: "Unauthorized", Message: "not authorized: writes are disabled for this address", Local: true}
}

// NoClusterFailure is the answer when no connection to a cluster is configured for the address of the request.
func NoClusterFailure() *Failure {
	return &Failure{Code: 1, CodeName: "InternalError", Message: "no connection to a cluster is configured for this address", Local: true}
}

// ClosedFailure is the answer once the connection to the cluster has been closed (the proxy is shutting down).
func ClosedFailure(cause error) *Failure {
	return &Failure{Code: 91, CodeName: "ShutdownInProgress", Message: "the proxy is shutting down", Cause: cause, Retry: true}
}

// NoServerFailure is the answer when no server of the cluster could be selected for the request.
func NoServerFailure(cause error) *Failure {
	if closing(cause) {
		return ClosedFailure(cause)
	}
	return &Failure{Code: 6, CodeName: "HostUnreachable", Message: "no server of the cluster is available for this request", Cause: cause, Retry: true}
}

// CheckoutFailure is the answer when no connection to the chosen server could be checked out. When the request waited
// for the whole server selection timeout (the pool is full and nothing was returned in time) it is a timeout, which a
// driver does not retry: the proxy is saturated and a retry would only queue again.
func CheckoutFailure(cause error) *Failure {
	if closing(cause) {
		return ClosedFailure(cause)
	}
	if errors.Is(cause, context.DeadlineExceeded) {
		return &Failure{Code: 50, CodeName: "MaxTimeMSExpired", Message: "timed out waiting for a connection to the cluster", Cause: cause}
	}
	return &Failure{Code: 6, CodeName: "HostUnreachable", Message: "could not get a connection to the cluster", Cause: cause, Retry: true}
}

// UpstreamFailure is the answer when the connection to the cluster broke while the request was on it.
func UpstreamFailure(cause error) *Failure {
	if closing(cause) {
		f := ClosedFailure(cause)
		f.Sent = true
		return f
	}
	return &Failure{Code: 9001, CodeName: "SocketException", Message: "the connection to the cluster failed", Cause: cause, Retry: true, Sent: true}
}

// InternalFailure is the answer to a failure that is a bug or an unexpected state of the proxy.
func InternalFailure(cause error, sent bool) *Failure {
	return &Failure{Code: 1, CodeName: "InternalError", Message: "internal error in the proxy", Cause: cause, Sent: sent}
}

// closing reports whether the cause is the cancellation that Close sends to the requests in flight.
func closing(err error) bool { return errors.Is(err, context.Canceled) }

// labels returns the error labels for a failure of the request op.
func (f *Failure) labels(op Operation) []string {
	if !f.Retry {
		return nil
	}
	inTxn := op.TransactionDetails() != nil
	if cmd, _ := op.CommandAndCollection(); cmd == CommitTransaction && f.Sent {
		return []string{LabelUnknownTransactionCommit, LabelRetryableWrite}
	}
	if inTxn {
		return []string{LabelTransientTransaction}
	}
	return []string{LabelRetryableWrite}
}

// FailureReply returns the reply for a request that failed with a Failure, and the Failure. The reply is nil when err is
// not a Failure, or when the request has no reply form (an unacknowledged write, the legacy OP_INSERT and the like): the
// caller ends the connection then, as the only way left to say that the request failed.
func FailureReply(op Operation, err error) (*Message, *Failure) {
	var f *Failure
	if !errors.As(err, &f) {
		return nil, nil
	}
	return NewErrorReplyLabels(op, f.Code, f.CodeName, f.Message, f.labels(op)), f
}
