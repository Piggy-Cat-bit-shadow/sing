package pause

import (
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
		"first pause": pauseDone,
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
