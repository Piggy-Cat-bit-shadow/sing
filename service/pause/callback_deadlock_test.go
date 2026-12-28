package pause

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// A pause callback is allowed to take the consumer's state lock. If the consumer
// holding that lock then enters the pause manager (even an idempotent call), the
// manager must not keep its own lock across the callback: that produces the
// callback/stateAccess lock inversion seen in the WireGuard suspend path.
func TestPauseCallbackDoesNotInvertWithConsumerStateAccess(t *testing.T) {
	_, manager, cancel := newTestManager(t)
	defer cancel()

	var stateAccess sync.Mutex
	stateAccess.Lock()
	callbackEntered := make(chan struct{})
	element := manager.RegisterCallback(func(event int) {
		if event != EventDevicePaused {
			return
		}
		close(callbackEntered)
		stateAccess.Lock()
		stateAccess.Unlock()
	})
	defer manager.UnregisterCallback(element)

	pauseDone := make(chan struct{})
	go func() {
		manager.DevicePause()
		close(pauseDone)
	}()
	select {
	case <-callbackEntered:
	case <-time.After(time.Second):
		stateAccess.Unlock()
		t.Fatal("device-pause callback did not start")
	}

	// The manager is already paused, so this idempotent entry must return. On
	// the buggy manager it waits for the first call to release access, while the
	// first call's callback waits for stateAccess held here.
	secondDone := make(chan struct{})
	go func() {
		manager.DevicePause()
		close(secondDone)
	}()
	blocked := false
	select {
	case <-secondDone:
	case <-time.After(250 * time.Millisecond):
		blocked = true
	}
	stateAccess.Unlock()
	for name, done := range map[string]<-chan struct{}{
		"first pause":  pauseDone,
		"second pause": secondDone,
	} {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Errorf("%s did not finish after stateAccess was released", name)
		}
	}
	if blocked {
		t.Fatal("an idempotent DevicePause blocked behind a callback holding stateAccess: callback/stateAccess inversion")
	}
}

// The synchronous boundary must still preserve the registry order for each
// event after the callback lock is released and the dispatch is snapshotted.
func TestCallbacksKeepRegistrationOrderPerEvent(t *testing.T) {
	_, manager, cancel := newTestManager(t)
	defer cancel()

	var mu sync.Mutex
	var got []string
	for _, name := range []string{"first", "second", "third"} {
		name := name
		element := manager.RegisterCallback(func(event int) {
			mu.Lock()
			got = append(got, fmt.Sprintf("%s:%d", name, event))
			mu.Unlock()
		})
		defer manager.UnregisterCallback(element)
	}
	manager.DevicePause()
	manager.NetworkPause()
	manager.DeviceWake()
	manager.NetworkWake()

	var want []string
	for _, event := range []int{EventDevicePaused, EventNetworkPause, EventDeviceWake, EventNetworkWake} {
		for _, name := range []string{"first", "second", "third"} {
			want = append(want, fmt.Sprintf("%s:%d", name, event))
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("callback order = %v, want %v", got, want)
	}
}

// Repeating the state that is already current is a no-op by contract. It must
// also be safe when done from inside the callback for that state.
func TestPauseCallbackCanRepeatCurrentState(t *testing.T) {
	_, manager, cancel := newTestManager(t)
	defer cancel()
	element := manager.RegisterCallback(func(event int) {
		switch event {
		case EventDevicePaused:
			manager.DevicePause()
		case EventDeviceWake:
			manager.DeviceWake()
		case EventNetworkPause:
			manager.NetworkPause()
		case EventNetworkWake:
			manager.NetworkWake()
		}
	})
	defer manager.UnregisterCallback(element)

	done := make(chan struct{})
	go func() {
		manager.DevicePause()
		manager.DeviceWake()
		manager.NetworkPause()
		manager.NetworkWake()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("repeating the current pause state from its callback blocked")
	}
	if manager.IsPaused() || manager.IsDevicePaused() || manager.IsNetworkPaused() {
		t.Fatal("manager did not return to active after the four transitions")
	}
}
