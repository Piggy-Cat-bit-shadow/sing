package cache

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestAuditCacheSelfCloneReturns pins the lock-order boundary: CloneTo locked the
// source and then the same cache as target on its own non-reentrant mutex and hung.
func TestAuditCacheSelfCloneReturns(t *testing.T) {
	cache := New[int, string](WithSize[int, string](4))
	cache.Store(1, "one")
	cache.Store(2, "two")
	if _, ok := cache.Load(1); !ok {
		t.Fatal("missing value")
	}
	done := make(chan struct{})
	go func() {
		cache.CloneTo(cache)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("CloneTo(self) deadlocked on its own mutex")
	}
	if value, ok := cache.Load(1); !ok || value != "one" {
		t.Fatalf("self clone lost entry 1: %q %v", value, ok)
	}
	if value, ok := cache.Load(2); !ok || value != "two" {
		t.Fatalf("self clone lost entry 2: %q %v", value, ok)
	}
}

// TestAuditCacheConcurrentOppositeClones runs two CloneTo calls in opposite
// directions at the same time. Holding the source lock while acquiring the target
// lock made this an AB-BA deadlock; snapshots keep only one lock held at a time.
func TestAuditCacheConcurrentOppositeClones(t *testing.T) {
	first := New[int, int](WithSize[int, int](8))
	second := New[int, int](WithSize[int, int](8))
	for i := 0; i < 8; i++ {
		first.Store(i, i)
		second.Store(100+i, i)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			first.CloneTo(second)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			second.CloneTo(first)
		}
	}()
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("opposite-direction CloneTo calls deadlocked")
	}
	first.mu.Lock()
	firstLen := first.lru.Len()
	firstMapLen := len(first.cache)
	first.mu.Unlock()
	second.mu.Lock()
	secondLen := second.lru.Len()
	secondMapLen := len(second.cache)
	second.mu.Unlock()
	if firstLen != firstMapLen || secondLen != secondMapLen {
		t.Fatalf("list/map diverged: first %d/%d second %d/%d", firstLen, firstMapLen, secondLen, secondMapLen)
	}
	if firstLen > 8 || secondLen > 8 {
		t.Fatalf("clone exceeded target maxSize: %d %d", firstLen, secondLen)
	}
}

// TestAuditCacheLRUAndExpiry covers normal eviction order, LRU touch, expiry and
// the eviction callback count.
func TestAuditCacheLRUAndExpiry(t *testing.T) {
	var evicted atomic.Int32
	cache := New[int, int](WithSize[int, int](2), WithEvict[int, int](func(key int, value int) {
		evicted.Add(1)
	}))
	cache.Store(1, 10)
	cache.Store(2, 20)
	if value, ok := cache.Load(1); !ok || value != 10 {
		t.Fatal("missing 1")
	}
	cache.Store(3, 30) // 2 must be the LRU now
	if cache.Exist(2) {
		t.Fatal("LRU entry 2 was not evicted")
	}
	if !cache.Exist(1) || !cache.Exist(3) {
		t.Fatal("recently used entries were evicted")
	}
	if got := evicted.Load(); got != 1 {
		t.Fatalf("evictions = %d, want 1", got)
	}
	cache.Store(1, 11)
	if value, ok := cache.Load(1); !ok || value != 11 {
		t.Fatal("Store did not replace existing value")
	}

	aged := New[int, int](WithAge[int, int](10))
	aged.Store(7, 70)
	aged.mu.Lock()
	aged.cache[7].Value.expires = time.Now().Unix() - 1
	aged.mu.Unlock()
	if aged.Exist(7) {
		t.Fatal("Exist reported an expired entry")
	}
	if _, ok := aged.Load(7); ok {
		t.Fatal("Load returned an expired entry")
	}
}

// TestAuditCacheLoadOrStore covers the single-flight constructor semantics and
// the bounded-growth contract under bursts.
func TestAuditCacheLoadOrStore(t *testing.T) {
	cache := New[int, string](WithSize[int, string](4))
	var constructorCalls atomic.Int32
	constructor := func() string {
		return string(rune('a' + constructorCalls.Add(1) - 1))
	}
	first, loaded := cache.LoadOrStore(1, constructor)
	if loaded || first != "a" {
		t.Fatalf("first LoadOrStore = %q loaded=%v", first, loaded)
	}
	again, loaded := cache.LoadOrStore(1, constructor)
	if !loaded || again != first || constructorCalls.Load() != 1 {
		t.Fatalf("second LoadOrStore = %q loaded=%v calls=%d", again, loaded, constructorCalls.Load())
	}
	for key := 2; key <= 20; key++ {
		cache.LoadOrStore(key, constructor)
	}
	cache.mu.Lock()
	size := cache.lru.Len()
	mapLen := len(cache.cache)
	cache.mu.Unlock()
	if size > 4 || mapLen != size {
		t.Fatalf("size=%d map=%d, maxSize=4", size, mapLen)
	}
}

// TestAuditCacheConcurrentOperations runs Store/Load/LoadOrStore/Exist/Delete/Range
// and independent CloneTo targets from many goroutines; -race validates the lock
// discipline and the final list/map state must stay consistent and bounded.
func TestAuditCacheConcurrentOperations(t *testing.T) {
	cache := New[int, int](WithSize[int, int](16))
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			state := uint32(worker + 1)
			for step := 0; step < 800; step++ {
				state = state*1664525 + 1013904223
				key := int(state % 32)
				switch state % 5 {
				case 0:
					cache.Store(key, int(state))
				case 1:
					cache.Load(key)
				case 2:
					cache.LoadOrStore(key, func() int { return int(state) })
				case 3:
					cache.Exist(key)
				default:
					cache.Delete(key)
				}
				if step%100 == 0 {
					count := 0
					cache.Range(func(key int, value int) { count++ })
					target := New[int, int](WithSize[int, int](8))
					cache.CloneTo(target)
				}
			}
		}()
	}
	wg.Wait()
	cache.mu.Lock()
	size := cache.lru.Len()
	mapLen := len(cache.cache)
	cache.mu.Unlock()
	if size > 16 || mapLen != size {
		t.Fatalf("final size=%d map=%d, maxSize=16", size, mapLen)
	}
}
