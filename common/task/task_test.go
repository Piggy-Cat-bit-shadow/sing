package task

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestEmptyGroupRunReturns pins the boundary case of a group with no tasks: there is
// no goroutine that can ever decrement the task count, so Run used to wait forever
// on taskCancelContext.Done for a context that is never cancelled.
func TestEmptyGroupRunReturns(t *testing.T) {
	var cleanupCalls atomic.Int32
	var group Group
	group.Cleanup(func() { cleanupCalls.Add(1) })
	done := make(chan error, 1)
	go func() {
		done <- group.Run(context.Background())
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("empty group returned %v, want nil", err)
		}
		if got := cleanupCalls.Load(); got != 1 {
			t.Fatalf("cleanup called %d times, want 1", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Group.Run blocked forever on an empty group")
	}
}

// TestGroupRunNormalAndErrors covers the ordinary path plus name decoration and the
// aggregation of errors from independent failing tasks.
func TestGroupRunNormalAndErrors(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(2)
	var group Group
	group.Append("first", func(ctx context.Context) error {
		wg.Done()
		wg.Wait()
		return nil
	})
	group.Append("second", func(ctx context.Context) error {
		wg.Done()
		wg.Wait()
		return errors.New("boom")
	})
	var cleanups atomic.Int32
	group.Cleanup(func() { cleanups.Add(1) })
	err := group.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "second: boom") {
		t.Fatalf("Run error = %v, want decorated second: boom", err)
	}
	if cleanups.Load() != 1 {
		t.Fatalf("cleanup called %d times, want 1", cleanups.Load())
	}
}

// TestGroupFastFailCancelsSiblings covers the failure path: one task failure cancels
// the shared context and the run returns the first failure once the others unwind.
func TestGroupFastFailCancelsSiblings(t *testing.T) {
	started := make(chan struct{})
	var group Group
	group.FastFail()
	group.Append("failing", func(ctx context.Context) error {
		<-started
		return errors.New("stop")
	})
	group.Append("waiter", func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return nil
	})
	err := group.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "failing: stop") {
		t.Fatalf("Run error = %v, want failing: stop", err)
	}
}

// TestGroupConcurrencyLimitAndCancellation covers the queue branch: no more than n
// tasks run at once, and a cancelled parent unblocks queued tasks without waiting for
// an idle token. It also verifies tokens are returned after every task finishes.
func TestGroupConcurrencyLimitAndCancellation(t *testing.T) {
	const limit = 2
	const total = 8
	var running, peak atomic.Int32
	release := make(chan struct{})
	var group Group
	group.Concurrency(limit)
	for index := 0; index < total; index++ {
		index := index
		group.Append("task", func(ctx context.Context) error {
			now := running.Add(1)
			for {
				old := peak.Load()
				if now <= old || peak.CompareAndSwap(old, now) {
					break
				}
			}
			defer running.Add(-1)
			if index < limit {
				<-release
			}
			return nil
		})
	}
	done := make(chan error, 1)
	go func() { done <- group.Run(context.Background()) }()
	deadline := time.Now().Add(2 * time.Second)
	for running.Load() < limit && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := running.Load(); got != limit {
		t.Fatalf("running = %d, want %d", got, limit)
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not finish after releasing blocked tasks")
	}
	if got := peak.Load(); got > limit {
		t.Fatalf("peak concurrency = %d, want <= %d", got, limit)
	}

	// Parent cancellation with a backed-up queue must return the context error
	// instead of waiting for every queued task to acquire a token.
	var queued Group
	queued.Concurrency(1)
	block := make(chan struct{})
	defer close(block)
	for index := 0; index < 4; index++ {
		queued.Append("blocked", func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return nil
			case <-block:
				return nil
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := make(chan error, 1)
	go func() { cancelled <- queued.Run(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-cancelled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled Run = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled group stayed blocked behind queued tasks")
	}
}
