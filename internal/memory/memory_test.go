package memory

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestLimitExceedsTotalConcurrent(t *testing.T) {
	mm := NewManager(100, zap.NewNop())

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 100 {
			mem := mm.AcquireMemory(context.Background(), 50)
			if mem != nil {
				mem.Release()
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			_, err := mm.Limit(150)
			if err == nil {
				t.Errorf("expected error when limit exceeds total")
				return
			}
			if !strings.Contains(err.Error(), "100") {
				t.Errorf("expected error to report total 100, got %v", err)
				return
			}
		}
	}()
	wg.Wait()
}

func TestNestedLimitEnforcesParent(t *testing.T) {
	parent := NewManager(100, zap.NewNop())
	child, err := parent.Limit(80)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	grandChild, err := child.Limit(60)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Consume 60 from parent directly, leaving only 40 available in parent.
	held := parent.AcquireMemory(context.Background(), 60)
	if held == nil {
		t.Fatal("failed to acquire memory from parent")
	}

	// Acquiring 50 from grandChild must fail/block because parent only has 40 available.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if mem := grandChild.AcquireMemory(ctx, 50); mem != nil {
		mem.Release()
		t.Fatal("grandChild acquired 50 memory even though parent only had 40 available")
	}

	// Once parent releases 20 (60 available), grandChild can acquire 50,
	// reducing parent's available memory to 10.
	held.ReleaseSome(20)
	mem := grandChild.AcquireMemory(context.Background(), 50)
	if mem == nil {
		t.Fatal("expected grandChild to acquire 50 memory")
	}
	if avail := parent.Status().Available; avail != 10 {
		t.Fatalf("expected parent available memory to be 10, got %d", avail)
	}
	mem.Release()
	held.Release()
	if avail := parent.Status().Available; avail != 100 {
		t.Fatalf("expected parent available memory to be 100, got %d", avail)
	}
}

func TestAcquireMemoryContextCanceled(t *testing.T) {
	mm := NewManager(100, zap.NewNop())

	// Already-canceled context should return nil immediately.
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if mem := mm.AcquireMemory(canceledCtx, 50); mem != nil {
		mem.Release()
		t.Fatal("expected nil for already-canceled context")
	}

	// Hold all memory so the next AcquireMemory must wait.
	held := mm.AcquireMemory(context.Background(), 100)
	if held == nil {
		t.Fatal("failed to acquire initial memory")
	}
	defer held.Release()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan Memory, 1)
	go func() {
		done <- mm.AcquireMemory(ctx, 50)
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case mem := <-done:
		if mem != nil {
			mem.Release()
			t.Fatal("expected nil memory after context cancellation")
		}
	case <-time.After(time.Second):
		t.Fatal("AcquireMemory deadlocked after context cancellation")
	}
}

func TestAcquireMemoryCanceledWaiterPassesWakeup(t *testing.T) {
	mm := NewManager(100, zap.NewNop())

	held := mm.AcquireMemory(context.Background(), 100)
	if held == nil {
		t.Fatal("failed to acquire initial memory")
	}

	// first waiter gets canceled, second one should still be served
	ctx, cancel := context.WithCancel(context.Background())
	canceled := make(chan Memory, 1)
	go func() {
		canceled <- mm.AcquireMemory(ctx, 50)
	}()
	time.Sleep(20 * time.Millisecond)

	waiting := make(chan Memory, 1)
	go func() {
		waiting <- mm.AcquireMemory(context.Background(), 50)
	}()
	time.Sleep(20 * time.Millisecond)

	// cancel and release right away so the canceled waiter wakes up with
	// enough memory available
	cancel()
	held.Release()

	select {
	case mem := <-canceled:
		if mem != nil {
			t.Fatal("expected nil memory for canceled waiter")
		}
	case <-time.After(time.Second):
		t.Fatal("canceled waiter did not return")
	}

	select {
	case mem := <-waiting:
		if mem == nil {
			t.Fatal("expected second waiter to acquire memory")
		}
		mem.Release()
	case <-time.After(time.Second):
		t.Fatal("second waiter was not woken up")
	}

	if avail := mm.Status().Available; avail != 100 {
		t.Fatalf("expected 100 available memory, got %d", avail)
	}
}
