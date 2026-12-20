package cache

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sagernet/sing/common/x/list"
)

// TestAuditR22CacheClearRemovesAllEntries is the direct regression for the
// v0.9.0-beta.4 Clear bug: the loop advanced with element.Next() after
// deleteElement had cleared the removed node's links, so only the first entry
// disappeared. Clear must empty list, map, Range and Exist for every entry and
// call onEvict once per removed entry.
func TestAuditR22CacheClearRemovesAllEntries(t *testing.T) {
	type eviction struct{ key, value int }
	var evicted []eviction
	cache := New[int, int](WithEvict[int, int](func(key int, value int) {
		evicted = append(evicted, eviction{key, value})
	}))
	for i := 0; i < 5; i++ {
		cache.Store(i, i*10)
	}
	cache.Clear()
	if cache.lru.Len() != 0 || len(cache.cache) != 0 || cache.lru.Front() != nil || cache.lru.Back() != nil {
		t.Fatalf("Clear left lru.Len=%d map=%d front=%v back=%v", cache.lru.Len(), len(cache.cache), cache.lru.Front(), cache.lru.Back())
	}
	for i := 0; i < 5; i++ {
		if cache.Exist(i) {
			t.Fatalf("Exist(%d) true after Clear", i)
		}
		if _, ok := cache.Load(i); ok {
			t.Fatalf("Load(%d) present after Clear", i)
		}
	}
	count := 0
	cache.Range(func(key int, value int) { count++ })
	if count != 0 {
		t.Fatalf("Range visited %d entries after Clear", count)
	}
	if len(evicted) != 5 {
		t.Fatalf("onEvict called %d times, want 5", len(evicted))
	}
	seen := make(map[int]int)
	for _, item := range evicted {
		if _, duplicate := seen[item.key]; duplicate {
			t.Fatalf("onEvict called twice for key %d", item.key)
		}
		seen[item.key] = item.value
		if item.value != item.key*10 {
			t.Fatalf("onEvict key %d value %d, want %d", item.key, item.value, item.key*10)
		}
	}
	// Clear on an already empty cache is a no-op.
	cache.Clear()
	if len(evicted) != 5 {
		t.Fatalf("second Clear called onEvict again: %d", len(evicted))
	}
}

// TestAuditR22CacheClearIteratorAndReuse checks that removing through Clear
// leaves old list elements detached (Next/Prev/List nil), a stale Remove is a
// no-op, and the cache still follows LRU order and maxSize after reuse.
func TestAuditR22CacheClearIteratorAndReuse(t *testing.T) {
	cache := New[int, int](WithSize[int, int](3))
	cache.Store(1, 1)
	cache.Store(2, 2)
	cache.Store(3, 3)
	if _, ok := cache.Load(1); !ok { // order: 2, 3, 1
		t.Fatal("Load(1) failed")
	}
	first := cache.lru.Front()
	second := first.Next()
	cache.Clear()
	checkDetached := func(index int, element *list.Element[*entry[int, int]]) {
		if element == nil {
			t.Fatalf("element %d was nil before Clear", index)
		}
		if element.List() != nil || element.Next() != nil || element.Prev() != nil {
			t.Fatalf("cleared element %d still linked: list=%v next=%v prev=%v", index, element.List(), element.Next(), element.Prev())
		}
	}
	checkDetached(0, first)
	checkDetached(1, second)
	if cache.lru.Front() != nil || cache.lru.Back() != nil || cache.lru.Len() != 0 {
		t.Fatalf("Clear left links: front=%v back=%v len=%d", cache.lru.Front(), cache.lru.Back(), cache.lru.Len())
	}
	// A stale element handed out before Clear cannot shrink or corrupt the list.
	cache.lru.Remove(first)
	if cache.lru.Len() != 0 {
		t.Fatalf("stale Remove changed cleared list len to %d", cache.lru.Len())
	}

	// Reuse after Clear: inserting 10,11,12 then touching 10 and storing 13
	// must evict 11 only, leaving front-to-back order 12, 10, 13.
	cache.Store(10, 10)
	cache.Store(11, 11)
	cache.Store(12, 12)
	if _, ok := cache.Load(10); !ok {
		t.Fatal("Load(10) failed")
	}
	cache.Store(13, 13)
	if cache.Exist(11) {
		t.Fatal("LRU entry 11 not evicted after Clear reuse")
	}
	if !cache.Exist(10) || !cache.Exist(12) || !cache.Exist(13) {
		t.Fatal("recent entries missing after Clear reuse")
	}
	var order []int
	cache.Range(func(key int, value int) { order = append(order, key) })
	want := []int{12, 10, 13}
	if len(order) != len(want) {
		t.Fatalf("LRU order after Clear = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("LRU order after Clear = %v, want %v", order, want)
		}
	}
}

// TestAuditR22CacheClearConcurrent races Clear with Store/Load/LoadOrStore/
// Exist/Delete/Range and a recent-touch path; -race validates lock discipline,
// and a final Clear must leave a consistent empty list/map.
func TestAuditR22CacheClearConcurrent(t *testing.T) {
	var evicted atomic.Int64
	cache := New[int, int](WithSize[int, int](32), WithEvict[int, int](func(key int, value int) {
		evicted.Add(1)
	}))
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			state := uint32(worker + 1)
			for step := 0; step < 400; step++ {
				state = state*1664525 + 1013904223
				key := int(state % 64)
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
				if worker == 0 && step%7 == 0 {
					cache.Clear()
				}
				if step%37 == 0 {
					cache.Range(func(key int, value int) {})
				}
				if step%53 == 0 {
					target := New[int, int](WithSize[int, int](4))
					cache.CloneTo(target)
				}
			}
		}()
	}
	wg.Wait()
	cache.Clear()
	if cache.lru.Len() != 0 || len(cache.cache) != 0 || cache.lru.Front() != nil || cache.lru.Back() != nil {
		t.Fatalf("final Clear not empty: len=%d map=%d front=%v back=%v", cache.lru.Len(), len(cache.cache), cache.lru.Front(), cache.lru.Back())
	}
	cache.Store(99, 990)
	if value, ok := cache.Load(99); !ok || value != 990 {
		t.Fatalf("unusable after concurrent Clear: %v %v", value, ok)
	}
}
