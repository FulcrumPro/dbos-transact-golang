package sysdb

import (
	"context"
	"errors"
	"testing"
	"time"
)

func hangUntilDone(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestWithCallTimeoutErrors(t *testing.T) {
	t.Run("call deadline", func(t *testing.T) {
		err := WithCallTimeout(context.Background(), 10*time.Millisecond, hangUntilDone)
		if !errors.Is(err, ErrCallTimeout) {
			t.Fatalf("want ErrCallTimeout, got %v", err)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a call timeout must not read as the caller's deadline: %v", err)
		}
	})
	t.Run("caller deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		err := WithCallTimeout(ctx, time.Minute, hangUntilDone)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrCallTimeout) {
			t.Fatalf("want the caller's context.DeadlineExceeded, got %v", err)
		}
	})
	t.Run("call error before the deadline", func(t *testing.T) {
		want := errors.New("boom")
		err := WithCallTimeout(context.Background(), time.Minute, func(context.Context) error { return want })
		if err != want {
			t.Fatalf("want the call's own error, got %v", err)
		}
	})
}

// Retry treats a call timeout as a broken connection: it runs the call again
// instead of returning, as it does for any other context.DeadlineExceeded.
func TestRetryRunsATimedOutCallAgain(t *testing.T) {
	calls := 0
	err := Retry(context.Background(), func() error {
		calls++
		if calls == 1 {
			return WithCallTimeout(context.Background(), time.Millisecond, hangUntilDone)
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("want success on the second call, got %v after %d calls", err, calls)
	}

	calls = 0
	err = Retry(context.Background(), func() error {
		calls++
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		defer cancel()
		return hangUntilDone(ctx)
	})
	if !errors.Is(err, context.DeadlineExceeded) || calls != 1 {
		t.Fatalf("want the caller's deadline returned after one call, got %v after %d calls", err, calls)
	}
}
