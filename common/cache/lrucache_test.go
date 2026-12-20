package cache

import (
	"testing"
	"time"
)

// TestCloneToDoesNotShareEntries pins value isolation between the source cache and
// its clone. CloneTo used to push the source's *entry pointers into the clone's
// list, so Store on the clone rewrote the source's value/expiry, and a concurrent
// Load on the source raced with that write (the two caches have independent
// mutexes).
func TestCloneToDoesNotShareEntries(t *testing.T) {
	source := New[int, string](WithSize[int, string](4))
	source.Store(1, "source")

	clone := New[int, string](WithSize[int, string](4))
	source.CloneTo(clone)

	clone.Store(1, "clone")
	value, ok := source.Load(1)
	if !ok || value != "source" {
		t.Fatalf("Store on the clone changed the source entry: value=%q ok=%v", value, ok)
	}
	value, ok = clone.Load(1)
	if !ok || value != "clone" {
		t.Fatalf("clone value = %q ok=%v, want %q", value, ok, "clone")
	}

	clone.Delete(1)
	if _, ok = source.Load(1); !ok {
		t.Fatal("Delete on the clone removed the source entry")
	}
}

// TestCloneToSurvivesSourceMutation is the reverse direction: after cloning,
// mutating the source's value must not change what the clone sees.
func TestCloneToSurvivesSourceMutation(t *testing.T) {
	source := New[int, string](WithSize[int, string](4))
	source.Store(1, "before")
	clone := New[int, string](WithSize[int, string](4))
	source.CloneTo(clone)
	source.Store(1, "after")
	value, ok := clone.Load(1)
	if !ok || value != "before" {
		t.Fatalf("Store on the source changed the clone entry: value=%q ok=%v", value, ok)
	}
}

// TestExistDoesNotReportExpiredEntries pins expiry consistency: Load treats an
// entry past its maxAge as absent (and evicts it); Exist must not keep reporting an
// expired entry as present until some unrelated operation happens to expire it.
func TestExistDoesNotReportExpiredEntries(t *testing.T) {
	cache := New[int, string](WithAge[int, string](1))
	cache.Store(1, "value")
	if !cache.Exist(1) {
		t.Fatal("fresh entry must exist")
	}
	cache.mu.Lock()
	cache.cache[1].Value.expires = time.Now().Unix() - 1
	cache.mu.Unlock()
	if cache.Exist(1) {
		t.Fatal("Exist reported an expired entry as present")
	}
	if _, ok := cache.Load(1); ok {
		t.Fatal("Load returned the expired entry")
	}
}

// TestCloneToRespectsTargetCapacity pins that a clone into a bounded cache obeys
// the target's maxSize instead of importing the source's larger population.
func TestCloneToRespectsTargetCapacity(t *testing.T) {
	source := New[int, int](WithSize[int, int](8))
	for key := 0; key < 6; key++ {
		source.Store(key, key)
	}
	clone := New[int, int](WithSize[int, int](2))
	source.CloneTo(clone)
	if got := len(clone.cache); got > 2 {
		t.Fatalf("clone kept %d entries, target maxSize is 2", got)
	}
}
