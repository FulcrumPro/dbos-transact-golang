package sysdb

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// DefaultCallTimeout bounds one system-database call that the runtime makes on
// its own behalf: a queue poll, a status write, a result poll, a schedule tick.
//
// Without a bound, a call on a connection whose peer went away without a FIN or
// RST blocks until the kernel gives up retransmitting, about 15 minutes on
// Linux. TCP keepalive does not help: it probes idle sockets only, and a socket
// with an unanswered query is not idle. The pool does not help either: it pings
// a connection before reuse only after a second of idleness, that ping has no
// deadline of its own, and a busy queue reuses its connections sooner anyway.
//
// The calls it bounds are queue, status and schedule reads and writes that take
// milliseconds in normal operation, so 30 seconds is far above normal and far
// below the kernel's limit.
const DefaultCallTimeout = 30 * time.Second

// ErrCallTimeout reports a system-database call that ran past its call
// timeout. Retry treats it as a broken connection.
var ErrCallTimeout = errors.New("system database call timed out")

var errCallDeadline = errors.New("system database call deadline")

// WithCallTimeout runs call with a context that ends timeout from now, or at
// ctx's end if that comes first. A zero timeout means DefaultCallTimeout.
//
// When the call deadline, not ctx, ends a failed call, the error wraps
// ErrCallTimeout instead of the driver's error, so Retry runs the call again
// rather than stopping on context.DeadlineExceeded. pgx closes a connection
// whose read ran past its context's deadline, and the pool discards a closed
// connection when it is released, so the next attempt gets another connection.
func WithCallTimeout(ctx context.Context, timeout time.Duration, call func(context.Context) error) error {
	_, err := WithCallTimeoutResult(ctx, timeout, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, call(ctx)
	})
	return err
}

// WithCallTimeoutResult is WithCallTimeout for a call that returns a value.
func WithCallTimeoutResult[T any](ctx context.Context, timeout time.Duration, call func(context.Context) (T, error)) (T, error) {
	if timeout <= 0 {
		timeout = DefaultCallTimeout
	}
	callCtx, cancel := context.WithTimeoutCause(ctx, timeout, errCallDeadline)
	defer cancel()
	result, err := call(callCtx)
	if err != nil && ctx.Err() == nil && errors.Is(context.Cause(callCtx), errCallDeadline) {
		return result, fmt.Errorf("%w after %s: %v", ErrCallTimeout, timeout, err)
	}
	return result, err
}
